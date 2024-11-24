use crate::{airport::Airport, plane::Plane};
use walkers::{extras::Style, Position};

#[derive(Clone)]
pub struct State {
    pub airports: Vec<Airport>,
    pub planes: Vec<Plane>,
    pub connected: bool,
    pub error_message: Option<String>,
}

impl State {
    pub fn new() -> Self {
        let airports = vec![
            Airport {
                position: Position::from_lat_lon(-34.8222, -58.5358),
                name: String::from("Ezeiza"),
                icon: '🏢',
                style: Style::default(),
                planes: vec![
                    Plane {
                        position: Position::from_lat_lon(-33.8688, -59.5000),
                        name: String::from("AR1420"),
                        icon: "✈️".chars().nth(0).unwrap().to_string(),
                        style: Style::default(),
                    },
                    Plane {
                        position: Position::from_lat_lon(27.9506, -15.5657),
                        name: String::from("ZZ826"),
                        icon: "✈️".chars().nth(0).unwrap().to_string(),
                        style: Style::default(),
                    },
                ],
            },
            Airport {
                position: Position::from_lat_lon(28.0445, -15.4177),
                name: String::from("Gran Canaria"),
                icon: '🏢',
                style: Style::default(),
                planes: vec![
                    Plane {
                        position: Position::from_lat_lon(-37.0000, -64.0000),
                        name: String::from("LA7504"),
                        icon: "✈️".chars().nth(0).unwrap().to_string(),
                        style: Style::default(),
                    },
                    Plane {
                        position: Position::from_lat_lon(-32.0000, -62.0000),
                        name: String::from("AR1132"),
                        icon: "✈️".chars().nth(0).unwrap().to_string(),
                        style: Style::default(),
                    },
                    Plane {
                        position: Position::from_lat_lon(-30.0000, -58.0000),
                        name: String::from("SS119"),
                        icon: "✈️".chars().nth(0).unwrap().to_string(),
                        style: Style::default(),
                    },
                    Plane {
                        position: Position::from_lat_lon(-34.0000, -70.0000),
                        name: String::from("LA0530"),
                        icon: "✈️".chars().nth(0).unwrap().to_string(),
                        style: Style::default(),
                    },
                ],
            },
            Airport {
                position: Position::from_lat_lon(-34.5589, -58.4159),
                name: String::from("Jorge Newbery"),
                icon: '🏢',
                style: Style::default(),
                planes: vec![Plane {
                    position: Position::from_lat_lon(-27.0000, -59.0000),
                    name: String::from("NN514"),
                    icon: "✈️".chars().nth(0).unwrap().to_string(),
                    style: Style::default(),
                }],
            },
        ];

        let planes = vec![
            Plane {
                position: Position::from_lat_lon(-33.8688, -59.5000),
                name: String::from("AR1420"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(27.9506, -15.5657),
                name: String::from("IB6845"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-37.0000, -64.0000),
                name: String::from("LA7504"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-32.0000, -62.0000),
                name: String::from("AR1132"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-30.0000, -58.0000),
                name: String::from("G32050"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-34.0000, -70.0000),
                name: String::from("LA0530"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-27.0000, -59.0000),
                name: String::from("AR2740"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
        ];

        Self { airports, planes, connected: false, error_message: None }
    }

    pub fn add_airport(&mut self, airport: Airport) {
        self.airports.push(airport);
    }

    pub fn add_plane(&mut self, plane: Plane) {
        self.planes.push(plane);
    }

    pub fn airports(&self) -> Vec<Airport> {
        self.airports.clone()
    }

    pub fn planes(&self) -> Vec<Plane> {
        self.planes.clone()
    }

    pub fn airport(&self, id: String) -> Option<Airport> {
        self.airports.iter().find(|&a| a.name == id).cloned()
    }

    pub fn plane(&self, id: String) -> Option<Plane> {
        self.planes.iter().find(|&p| p.name == id).cloned()
    }
}

impl Default for State {
    fn default() -> Self {
        Self::new()
    }
}
