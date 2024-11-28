//! Module for the plane
use walkers::{extras::Style, Position};

/// Struct for the plane
/// contains all the information of the plane
#[derive(Clone)]
pub struct Plane {
    pub position: Position,
    pub name: String,
    pub icon: String,
    pub style: Style,
    pub status: String,
    pub information: String,
    pub date_plane: String,
}

impl Plane {
    /// Creates a new plane with the position, name, status and date
    pub fn new(
        longitude: f64,
        latitude: f64,
        name: String,
        status: String,
        date_plane: String,
    ) -> Self {
        Self {
            position: Position::from_lon_lat(longitude, latitude),
            name,
            icon: "✈️".to_string(),
            style: Style::default(),
            status,
            information: "".to_string(),
            date_plane,
        }
    }

    /// Change the status of the plane
    pub fn change_status(&mut self, new_status: String) {
        self.status = new_status;
    }

    /// return the status of the plane
    pub fn return_last_status(&self) -> String {
        self.status.clone()
    }

    /// return the date
    pub fn get_date(&self) -> String {
        self.date_plane.clone()
    }
    
    /// set a new date
    pub fn set_date(&mut self, new_date: String) {
        self.date_plane = new_date;
    }
}
