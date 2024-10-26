use walkers::{extras::Style, Position};

#[derive(Clone)]
pub struct Airport {
    pub position: Position,
    pub name : String,
    pub icon: char,
    pub style: Style,
}
impl Airport {
    pub fn new(longitude: f64, latitude: f64, name: String) -> Self {
        Self {
            position: Position::from_lon_lat(longitude, latitude),
            name,
            icon: '🏢',
            style: Style::default(),
        }
    }
}