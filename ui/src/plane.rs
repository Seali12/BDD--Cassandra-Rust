use walkers::{extras::Style, Position};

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
    pub fn change_status(&mut self, new_status: String) {
        self.status = new_status;
    }
    pub fn return_last_status(&self) -> String {
        self.status.clone()
    }

    pub fn get_date(&self) -> String {
        self.date_plane.clone()
    }
    pub fn set_date(&mut self, new_date: String) {
        self.date_plane = new_date;
    }
}
