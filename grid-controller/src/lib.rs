//! Controller library (helpers, types, small units) - kept minimal for now to allow unit testing

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    #[test]
    fn simple_queue_behaviour() {
        let mut q: VecDeque<i32> = VecDeque::new();
        q.push_back(1);
        q.push_back(2);
        assert_eq!(q.pop_front(), Some(1));
        assert_eq!(q.pop_front(), Some(2));
        assert_eq!(q.pop_front(), None);
    }
}
