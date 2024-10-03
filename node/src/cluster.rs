use crate::node::Node;

/// List of nodes that make the whole system
#[derive(Debug)]
pub struct Cluster {
    pub nodes: Vec<Node>
}

impl Cluster {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new()
        }
    }
}

impl Default for Cluster {
    fn default() -> Self {
        Self::new()
    }
}
