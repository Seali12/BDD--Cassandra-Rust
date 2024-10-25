use walkers::{extras::Style, Position};

pub struct Plane<'a> {
    pub position: Position,
    pub name : String,
    pub icon: &'a str,
    pub style: Style,
}//icono del avion
impl Plane<'_> {
    pub fn new(longitude: f64, latitude: f64, name: String) -> Self {
        Self {
            position: Position::from_lon_lat(longitude, latitude),
            name,
            icon: "✈️",
            style: Style::default(),
        }
    }
}
