use std::collections::HashMap;

use crate::{airport::Airport, plane::Plane};

#[derive(Clone)]
pub struct State {
    pub airports: HashMap<String, Airport>,
    pub planes: HashMap<String, Plane>,
}

impl State {
    pub fn new() -> Self {
        Self {
            airports: HashMap::default(),
            planes: HashMap::default(),
        }
    }

    pub fn add_airport(&mut self, airport: Airport) {
        self.airports.insert(airport.clone().name, airport);
    }

    pub fn add_plane(&mut self, plane: Plane) {
        self.planes.insert(plane.clone().name, plane);
    }

    pub fn airports(&self) -> Vec<Airport> {
        self.airports.values().cloned().collect()
    }

    pub fn planes(&self) -> Vec<Plane> {
        self.planes.values().cloned().collect()
    }

    pub fn airport(&self, id: String) -> Option<Airport> {
        self.airports.get(&id).cloned()
    }

    pub fn plane(&self, id: String) -> Option<Plane> {
        self.planes.get(&id).cloned()
    }
}