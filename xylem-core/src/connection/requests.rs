use super::{FastHashMap, Hash, PendingRequest, QueuedRequest, INITIAL_PENDING_CAPACITY};

/// The configured depth fixes the representation for the connection's lifetime.
/// A queued request keeps its credit until the last byte is accepted, when
/// it becomes an awaiting request with that write's actual timestamp.
pub(super) enum Requests<Id> {
    One(Single<Id>),
    Pipelined {
        queued: std::collections::VecDeque<QueuedRequest<Id>>,
        awaiting: FastHashMap<Id, PendingRequest>,
    },
}

pub(super) enum Single<Id> {
    Idle,
    Queued(QueuedRequest<Id>),
    Awaiting(Id, PendingRequest),
}

impl<Id: Eq + Hash> Requests<Id> {
    pub fn new(depth: usize) -> Self {
        if depth == 1 {
            Self::One(Single::Idle)
        } else {
            Self::Pipelined {
                queued: Default::default(),
                awaiting: FastHashMap::with_capacity_and_hasher(
                    depth.min(INITIAL_PENDING_CAPACITY),
                    Default::default(),
                ),
            }
        }
    }

    pub fn depth(&self) -> usize {
        match self {
            Self::One(s) => usize::from(!matches!(s, Single::Idle)),
            Self::Pipelined { queued, awaiting } => queued.len() + awaiting.len(),
        }
    }

    pub fn clear(&mut self) {
        match self {
            Self::One(s) => *s = Single::Idle,
            Self::Pipelined { queued, awaiting } => {
                queued.clear();
                awaiting.clear();
            }
        }
    }

    pub fn clear_queued(&mut self) {
        match self {
            Self::One(s @ Single::Queued(_)) => *s = Single::Idle,
            Self::Pipelined { queued, .. } => queued.clear(),
            _ => {}
        }
    }

    pub fn queue(&mut self, request: QueuedRequest<Id>) {
        match self {
            Self::One(s) => {
                assert!(matches!(s, Single::Idle), "depth-one credit already occupied");
                *s = Single::Queued(request);
            }
            Self::Pipelined { queued, .. } => queued.push_back(request),
        }
    }

    pub fn queued_mut(&mut self) -> impl DoubleEndedIterator<Item = &mut QueuedRequest<Id>> {
        let (a, b): (&mut [_], &mut [_]) = match self {
            Self::One(Single::Queued(r)) => (std::slice::from_mut(r), &mut []),
            Self::One(_) => (&mut [], &mut []),
            Self::Pipelined { queued, .. } => queued.as_mut_slices(),
        };
        a.iter_mut().chain(b)
    }

    pub fn take_accepted(&mut self, end: u64) -> Option<QueuedRequest<Id>> {
        match self {
            Self::One(s) if matches!(&*s, Single::Queued(r) if r.end <= end) => {
                let Single::Queued(request) = std::mem::replace(s, Single::Idle) else {
                    unreachable!()
                };
                Some(request)
            }
            Self::Pipelined { queued, .. } if queued.front().is_some_and(|r| r.end <= end) => {
                queued.pop_front()
            }
            _ => None,
        }
    }

    pub fn insert(&mut self, id: Id, request: PendingRequest) {
        match self {
            Self::One(s) => {
                debug_assert!(matches!(s, Single::Idle));
                *s = Single::Awaiting(id, request);
            }
            Self::Pipelined { awaiting, .. } => {
                awaiting.insert(id, request);
            }
        }
    }

    pub fn get(&self, id: &Id) -> Option<&PendingRequest> {
        match self {
            Self::One(Single::Awaiting(tag, r)) if tag == id => Some(r),
            Self::Pipelined { awaiting, .. } => awaiting.get(id),
            _ => None,
        }
    }

    pub fn get_mut(&mut self, id: &Id) -> Option<&mut PendingRequest> {
        match self {
            Self::One(Single::Awaiting(tag, r)) if tag == id => Some(r),
            Self::Pipelined { awaiting, .. } => awaiting.get_mut(id),
            _ => None,
        }
    }

    pub fn remove(&mut self, id: &Id) -> Option<PendingRequest> {
        match self {
            Self::One(s) if matches!(&*s, Single::Awaiting(tag, _) if tag == id) => {
                let Single::Awaiting(_, r) = std::mem::replace(s, Single::Idle) else {
                    unreachable!()
                };
                Some(r)
            }
            Self::Pipelined { awaiting, .. } => awaiting.remove(id),
            _ => None,
        }
    }

    /// The requests sent and awaiting their responses, in no order
    pub fn awaiting(&self) -> impl Iterator<Item = (&Id, &PendingRequest)> {
        let (one, many) = match self {
            Self::One(Single::Awaiting(id, request)) => (Some((id, request)), None),
            Self::One(_) => (None, None),
            Self::Pipelined { awaiting, .. } => (None, Some(awaiting.iter())),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }

    pub fn count(&self, predicate: impl Fn(&PendingRequest) -> bool) -> usize {
        match self {
            Self::One(Single::Awaiting(_, r)) => usize::from(predicate(r)),
            Self::One(_) => 0,
            Self::Pipelined { awaiting, .. } => awaiting.values().filter(|r| predicate(r)).count(),
        }
    }
}
