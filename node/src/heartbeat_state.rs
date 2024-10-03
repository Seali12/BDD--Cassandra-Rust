/// Information about whether the node is dead or alive
/// Version is update every second. Generation should be different for each time
/// the node is restarted.
#[derive(Debug)]
pub struct HeartBeatState {
    pub generation: usize,
    pub version: usize, // Es igual que el heartbeat que habia antes en el node state
}

impl HeartBeatState {
    pub fn new() -> Self {
        Self {
            generation: 0,
            version: 0,
        }
    }
}

impl Default for HeartBeatState {
    fn default() -> Self {
        Self::new()
    }
}
