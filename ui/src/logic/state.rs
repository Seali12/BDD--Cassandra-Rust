// use std::collections::HashMap;

// use crate::{airport::Airport, plane::Plane};

// #[derive(Clone)]
// pub struct State {
//     //pub airports: HashMap<String, Airport>,
//     //pub planes: HashMap<String, Plane>,
//     pub airports: Vec<Airport>,
//     pub planes: Vec<Plane>,
// }

// impl State {
//     pub fn new() -> Self {
//         Self {
//             //airports: HashMap::default(),
//             //planes: HashMap::default(),
//             airports: Vec::new(),
//             planes: Vec::new(),
//         }
//     }

//     /*
//     pub fn add_airport(&mut self, airport: Airport) {
//         self.airports.insert(airport.clone().name, airport);
//     }

//     pub fn add_plane(&mut self, plane: Plane) {
//         self.planes.insert(plane.clone().name, plane);
//     }

//     pub fn airports(&self) -> Vec<Airport> {
//         self.airports.values().cloned().collect()
//     }

//     pub fn planes(&self) -> Vec<Plane> {
//         self.planes.values().cloned().collect()
//     }

//     pub fn airport(&self, id: String) -> Option<Airport> {
//         self.airports.get(&id).cloned()
//     }

//     pub fn plane(&self, id: String) -> Option<Plane> {
//         self.planes.get(&id).cloned()
//     }
//     */
// }
use std::collections::HashMap;

use crate::{airport::Airport, plane::Plane};
use walkers::{extras::Style, Position};

// Asumiendo que Position es una estructura definida en otro lugar del código

#[derive(Clone)]
pub struct State {
    pub airports: Vec<Airport>,
    pub planes: Vec<Plane>,
}

impl State {
pub fn new() -> Self {
    let airports = vec![
        Airport {
            position: Position::from_lat_lon(-34.8222, -58.5358), // Ezeiza International Airport
            name: String::from("Aeropuerto Ezeiza"),
            icon: '🏢',
            style: Style::default(),
            planes:vec![Plane {
                position: Position::from_lat_lon(-33.8688, -59.5000), // Near Buenos Aires
                name: String::from("AR1420"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(27.9506, -15.5657), // Near Canary Islands
                name: String::from("IB6845"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            }]
        },
        Airport {
            position: Position::from_lat_lon(28.0445, -15.4177), // Gran Canaria Airport
            name: String::from("Aeropuerto de Gran Canaria"),
            icon: '🏢',
            style: Style::default(),
            planes:vec![Plane {
                position: Position::from_lat_lon(-37.0000, -64.0000), // Over central Argentina
                name: String::from("LA7504"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-32.0000, -62.0000), // Over Argentina
                name: String::from("AR1132"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-30.0000, -58.0000), // Over Argentina
                name: String::from("G32050"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            },
            Plane {
                position: Position::from_lat_lon(-34.0000, -70.0000), // Over Chile
                name: String::from("LA0530"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            }],
        },
        Airport {
            position: Position::from_lat_lon(-34.5589, -58.4159), // Jorge Newbery Airfield
            name: String::from("Aeropuerto Jorge Newbery"),
            icon: '🏢',
            style: Style::default(),
            planes:vec![    Plane {
                position: Position::from_lat_lon(-27.0000, -59.0000), // Over northern Argentina
                name: String::from("AR2740"),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
            }]
        },
        /*
        Airport {
            position: Position::from_lat_lon(-31.3236, -64.2081), // Córdoba Airport
            name: String::from("Aeropuerto Internacional Ingeniero Ambrosio L.V. Taravella"),
            icon: '🏢',
            style: Style::default(),
        },
        Airport {
            position: Position::from_lat_lon(-32.8317, -68.7928), // Mendoza Airport
            name: String::from("Aeropuerto Internacional El Plumerillo"),
            icon: '🏢',
            style: Style::default(),
        },
        Airport {
            position: Position::from_lat_lon(-25.2867, -57.6333), // Asunción Airport
            name: String::from("Aeropuerto Internacional Silvio Pettirossi"),
            icon: '🏢',
            style: Style::default(),
        },
        Airport {
            position: Position::from_lat_lon(-33.3927, -70.7856), // Santiago Airport
            name: String::from("Aeropuerto Internacional Arturo Merino Benítez"),
            icon: '🏢',
            style: Style::default(),
        },
        */
    ];

    let planes = vec![
        Plane {
            position: Position::from_lat_lon(-33.8688, -59.5000), // Near Buenos Aires
            name: String::from("AR1420"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
        Plane {
            position: Position::from_lat_lon(27.9506, -15.5657), // Near Canary Islands
            name: String::from("IB6845"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
        Plane {
            position: Position::from_lat_lon(-37.0000, -64.0000), // Over central Argentina
            name: String::from("LA7504"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
        Plane {
            position: Position::from_lat_lon(-32.0000, -62.0000), // Over Argentina
            name: String::from("AR1132"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
        Plane {
            position: Position::from_lat_lon(-30.0000, -58.0000), // Over Argentina
            name: String::from("G32050"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
        Plane {
            position: Position::from_lat_lon(-34.0000, -70.0000), // Over Chile
            name: String::from("LA0530"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
        Plane {
            position: Position::from_lat_lon(-27.0000, -59.0000), // Over northern Argentina
            name: String::from("AR2740"),
            icon: "✈️".chars().nth(0).unwrap().to_string(),
            style: Style::default(),
        },
    ];

    Self {
        airports,
        planes,
    }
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