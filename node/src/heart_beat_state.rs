#[derive(Debug)]
pub struct HeartBeatState {
    pub generation: usize, 
    pub version: usize, // Es igual que el heartbeat que habia antes en el node state
}