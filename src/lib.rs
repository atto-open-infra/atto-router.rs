//! Bounded redirection. Use a tenant-scoped directory and authority.
//! Transport must authenticate the receiver, enforce the route epoch and
//! durably deduplicate by actor and message ID before acknowledging.
use atto_discovery::{Directory, Route};
use atto_object_store::ObjectStore;

#[derive(Debug, PartialEq, Eq)]
pub enum Delivery {
    Accepted,
    /// The receiver guarantees it did not accept this ID on this attempt.
    RejectedStale,
    /// Lost reply or network failure. Reconcile by stable ID before retry.
    Unknown,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Discovery(atto_discovery::Error),
    Sleeping,
    Unresolved,
    Unknown,
}
pub struct Message<'a> {
    pub actor: &'a str,
    pub id: &'a str,
    pub payload: &'a [u8],
}
pub fn send(
    directory: &mut Directory,
    authority: &impl ObjectStore,
    message: &Message<'_>,
    mut dispatch: impl FnMut(&Route, &Message<'_>) -> Delivery,
) -> Result<(), Error> {
    if message.actor.is_empty()
        || message.actor.len() > 128
        || message.id.is_empty()
        || message.id.len() > 256
        || message.id.contains('\0')
        || message.payload.len() > 1024 * 1024
    {
        return Err(Error::Invalid);
    }
    let mut route = match directory.hint(message.actor) {
        Some(hint) if hint.active => hint.clone(),
        _ => directory
            .refresh(authority, message.actor)
            .map_err(Error::Discovery)?,
    };
    for attempt in 0..2 {
        if !route.active {
            return Err(Error::Sleeping);
        }
        match dispatch(&route, message) {
            Delivery::Accepted => return Ok(()),
            Delivery::Unknown => return Err(Error::Unknown),
            Delivery::RejectedStale if attempt == 0 => {
                let next = directory
                    .refresh(authority, message.actor)
                    .map_err(Error::Discovery)?;
                if !next.active {
                    return Err(Error::Sleeping);
                }
                if next.epoch <= route.epoch {
                    return Err(Error::Unresolved);
                }
                route = next;
            }
            Delivery::RejectedStale => return Err(Error::Unresolved),
        }
    }
    Err(Error::Unresolved)
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_fencing::authority;
    use atto_object_store::MemoryStore;
    #[test]
    fn move_once_then_lose_reply() {
        let mut s = MemoryStore::default();
        let mut d = Directory::new(8).unwrap();
        let a = authority::create(&mut s, "x", "one", vec![]).unwrap();
        d.refresh(&s, "x").unwrap();
        let b = authority::transfer(&mut s, "x", &a.guard(), "two").unwrap();
        let msg = Message {
            actor: "x",
            id: "m",
            payload: b"order",
        };
        let mut calls = Vec::new();
        send(&mut d, &s, &msg, |route, m| {
            calls.push((route.owner.clone(), m.id.to_string()));
            if route.epoch == b.epoch {
                Delivery::Accepted
            } else {
                Delivery::RejectedStale
            }
        })
        .unwrap();
        assert_eq!(
            calls,
            vec![("one".into(), "m".into()), ("two".into(), "m".into())]
        );
        let mut attempts = 0;
        assert_eq!(
            send(&mut d, &s, &msg, |_, _| {
                attempts += 1;
                Delivery::Unknown
            }),
            Err(Error::Unknown)
        );
        assert_eq!(attempts, 1);
        authority::hibernate(&mut s, "x", &b.guard()).unwrap();
        assert_eq!(
            send(&mut d, &s, &msg, |_, _| Delivery::RejectedStale),
            Err(Error::Sleeping)
        );
        assert_eq!(
            send(&mut d, &s, &msg, |_, _| panic!("asleep")),
            Err(Error::Sleeping)
        );
    }
}
