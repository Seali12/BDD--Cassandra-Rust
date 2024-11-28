//! Module for the airport struct
use walkers::{extras::Style, Position};

use crate::plane::Plane;

///Struct for the airport
/// contains the position, name, icon, style and planes
#[derive(Clone)]
pub struct Airport {
    pub position: Position,
    pub name: String,
    pub icon: char,
    pub style: Style,
    pub planes: Vec<Plane>,
}

impl Airport {
    /// Create a new airport with the position, name
    pub fn new(longitude: f64, latitude: f64, name: String) -> Self {
        Self {
            position: Position::from_lon_lat(longitude, latitude),
            name,
            icon: '🏢',
            style: Style::default(),
            planes: vec![],
        }
    }

    /// Add a new plane to the airport
    pub fn add_new_plane_with_position(
        &mut self,
        plane_name: &str,
        longitude: f64,
        latitude: f64,
        status_plane: &str,
        plane_date: &str,
    ) {
        let plane: Plane = Plane::new(
            longitude,
            latitude,
            plane_name.to_string(),
            status_plane.to_string(),
            plane_date.to_string(),
        );
        
        self.planes.push(plane);
    }
}
