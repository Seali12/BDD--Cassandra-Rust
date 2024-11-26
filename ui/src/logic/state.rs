//! Module that contains the state of the ui
//! save the airports and planes

use std::{
    fs::File,
    io::{BufRead, BufReader},
};

use crate::{airport::Airport, plane::Plane};
use walkers::{extras::Style, Position};

/// Struct that contains the state of the ui
/// like the airports_origin and destiny and planes
#[derive(Clone)]
pub struct State {
    pub airports: Vec<Airport>,
    pub airports_destiny: Vec<Airport>,
    pub planes: Vec<Plane>,
}

impl State {
    fn read_airports_from_file(path: &str) -> Vec<Airport> {
        let file = File::open(path).unwrap_or_else(|_| panic!("Error opening file: {}", path));
        let reader = BufReader::new(file);
        let mut airports = Vec::new();

        for line in reader.lines() {
            let line = line.expect("failed to read the line");
            let parts: Vec<&str> = line.split(',').collect();

            if parts.len() == 3 {
                if let (Ok(lat), Ok(lon)) = (parts[1].parse::<f64>(), parts[2].parse::<f64>()) {
                    airports.push(Airport::new(lon, lat, parts[0].to_string()));
                }
            } else {
                let longitude = rand::random::<f64>() * 180.0 - 90.0;
                let latitude = rand::random::<f64>() * 360.0 - 180.0;
                airports.push(Airport::new(longitude, latitude, line));
            }
        }
        airports
    }
    /// Read the airports fromt the file and then charges in they place, also charges the planes
    pub fn new_airports_origin() -> Self {
        let airports = Self::read_airports_from_file("src/logic/airports_news/airportOrigin.txt");
        let airports_destiny =
            Self::read_airports_from_file("src/logic/airports_news/airportDestiny.txt");

        Self {
            airports,
            airports_destiny,
            planes: Vec::new(),
        }
    }
    /// Add a new airport to the state
    pub fn add_airport(&mut self, airport: Airport) {
        self.airports.push(airport);
    }
    /// Add a new plane to the state
    pub fn add_plane(&mut self, plane: Plane) {
        self.planes.push(plane);
    }
    /// Return the airports
    pub fn airports(&self) -> Vec<Airport> {
        self.airports.clone()
    }
    /// Return the airports destiny
    pub fn airports_destiny(&self) -> Vec<Airport> {
        self.airports_destiny.clone()
    }
    /// Return the planes
    pub fn planes(&self) -> Vec<Plane> {
        self.planes.clone()
    }
    /// Return the airport by the name
    pub fn airport(&self, id: String) -> Option<Airport> {
        self.airports.iter().find(|&a| a.name == id).cloned()
    }
    /// Return the plane by the name
    pub fn plane(&self, id: String) -> Option<Plane> {
        self.planes.iter().find(|&p| p.name == id).cloned()
    }
    /// Add the new plane in the airport and the airport destiny
    pub fn add_plane_to_airport(
        &mut self,
        airport_name: &str,
        airport_name_destiny: &str,
        plane_name: &str,
        status_plane: &str,
        plane_date: &str,
    ) -> Result<(), String> {
        // se genra una sola vez
        let longitude = rand::random::<f64>() * 180.0 - 90.0;
        let latitude = rand::random::<f64>() * 360.0 - 180.0;
        let new_plane = vec![
            airport_name,
            plane_name,
            status_plane,
            airport_name_destiny,
            plane_date,
        ];
        self.add_plane_to_the_airports(new_plane, longitude, latitude)?;

        if !self.planes.iter().any(|p| p.name == plane_name) {
            let new_plane = Plane {
                position: Position::from_lon_lat(longitude, latitude),
                name: plane_name.to_string(),
                icon: "✈️".chars().nth(0).unwrap().to_string(),
                style: Style::default(),
                status: status_plane.to_string(),
                information: "".to_string(),
                date_plane: plane_date.to_string(),
            };
            self.planes.push(new_plane);
        }

        Ok(())
    }

    // fn add_plane_to_the_airports(
    //     &mut self,
    //     plane: Vec<&str>,
    //     longitude: f64,
    //     latitude: f64,
    // ) -> Result<(), String> {
    //     let airport_name = plane[0];
    //     let plane_name = plane[1];
    //     let status_plane = plane[2];
    //     let airport_name_destiny = plane[3];
    //     let plane_date = plane[4];

    //     let airport_index = self
    //         .airports
    //         .iter()
    //         .position(|a| a.name == airport_name)
    //         .ok_or_else(|| format!("No se encontró el aeropuerto: {}", airport_name))?;
    //     let airport = &mut self.airports[airport_index];
    //     if airport.planes.iter().any(|p| p.name == plane_name) {
    //         return Err(format!(
    //             "El avión {} ya existe en el aeropuerto {}",
    //             plane_name, airport_name
    //         ));
    //     }
    //     airport.add_new_plane_with_position(
    //         plane_name,
    //         longitude,
    //         latitude,
    //         status_plane,
    //         plane_date,
    //     );
    //     let airport_index = self
    //         .airports_destiny
    //         .iter()
    //         .position(|a| a.name == airport_name_destiny)
    //         .ok_or_else(|| format!("No se encontró el aeropuerto: {}", airport_name_destiny))?;
    //     let airport = &mut self.airports_destiny[airport_index];
    //     if airport.planes.iter().any(|p| p.name == plane_name) {
    //         return Err(format!(
    //             "El avión {} ya existe en el aeropuerto {}",
    //             plane_name, airport_name_destiny
    //         ));
    //     }
    //     airport.add_new_plane_with_position(
    //         plane_name,
    //         longitude,
    //         latitude,
    //         status_plane,
    //         plane_date,
    //     );
    //     Ok(())
    // }
    fn add_plane_to_the_airports(
        &mut self,
        plane: Vec<&str>,
        longitude: f64,
        latitude: f64,
    ) -> Result<(), String> {
        let airport_name = plane[0];
        let plane_name = plane[1];
        let status_plane = plane[2];
        let airport_name_destiny = plane[3];
        let plane_date = plane[4];
    
        self.add_plane_to_airport_origin(airport_name, plane_name, longitude, latitude, status_plane, plane_date)?;
        self.add_plane_to_airport_destiny(airport_name_destiny, plane_name, longitude, latitude, status_plane, plane_date)?;
    
        Ok(())
    }
    
    fn add_plane_to_airport_origin(
        &mut self,
        airport_name: &str,
        plane_name: &str,
        longitude: f64,
        latitude: f64,
        status_plane: &str,
        plane_date: &str,
    ) -> Result<(), String> {
        let airport_index = self
            .airports
            .iter()
            .position(|a| a.name == airport_name)
            .ok_or_else(|| format!("No se encontró el aeropuerto: {}", airport_name))?;
        let airport = &mut self.airports[airport_index];
        if airport.planes.iter().any(|p| p.name == plane_name) {
            return Err(format!(
                "El avión {} ya existe en el aeropuerto {}",
                plane_name, airport_name
            ));
        }
        airport.add_new_plane_with_position(
            plane_name,
            longitude,
            latitude,
            status_plane,
            plane_date,
        );
        Ok(())
    }
    
    fn add_plane_to_airport_destiny(
        &mut self,
        airport_name_destiny: &str,
        plane_name: &str,
        longitude: f64,
        latitude: f64,
        status_plane: &str,
        plane_date: &str,
    ) -> Result<(), String> {
        let airport_index = self
            .airports_destiny
            .iter()
            .position(|a| a.name == airport_name_destiny)
            .ok_or_else(|| format!("No se encontró el aeropuerto: {}", airport_name_destiny))?;
        let airport = &mut self.airports_destiny[airport_index];
        if airport.planes.iter().any(|p| p.name == plane_name) {
            return Err(format!(
                "El avión {} ya existe en el aeropuerto {}",
                plane_name, airport_name_destiny
            ));
        }
        airport.add_new_plane_with_position(
            plane_name,
            longitude,
            latitude,
            status_plane,
            plane_date,
        );
        Ok(())
    }




    /// Charge the information from the plane so you can visualize it in the ui
    pub fn info_plane(&mut self, parts: Vec<&str>) {
        let plane_number = parts[0];
        let fuel = parts[1].trim();
        let speed = parts[2].trim();
        let coordenates: Vec<&str> = parts[3].split(":").collect();
        let latitude = coordenates[0].trim().parse().expect("no se pudo parsear a f64");
        let longitude = coordenates[1].trim().parse().expect("no se pudo parsear a f64");
        let airport_origin = parts[4];
        let airport_destiny = parts[5];
        let date = parts[6];

        // funcion actualizar el avion
        let update_plane = |plane: &mut Plane| {
            plane.position = Position::from_lat_lon(latitude, longitude);
            plane.information = format!(
                "
                Plane Number: {plane_number} 
                status: {}
                Fuel: {}   -  Speed: {} 
                Origin: {} - Destiny: {} 
                Date: {}
                Position: {}, {}",
                plane.status,
                fuel,
                speed,
                airport_origin,
                airport_destiny,
                date,
                longitude,
                latitude
            );
        };

        self.update_plane(airport_origin, plane_number, update_plane, airport_destiny);
    }

    fn update_plane(
        &mut self,
        airport_origin: &str,
        plane_number: &str,
        update_plane: impl Fn(&mut Plane),
        airport_destiny: &str,
    ) {
        if let Some(airport) = self
            .airports
            .iter_mut()
            .find(|a| a.name.trim() == airport_origin.trim())
        {
            if let Some(plane) = airport.planes.iter_mut().find(|p| p.name == plane_number) {
                update_plane(plane);
            }
        }

        if let Some(airport) = self
            .airports_destiny
            .iter_mut()
            .find(|a| a.name.trim() == airport_destiny.trim())
        {
            if let Some(plane) = airport.planes.iter_mut().find(|p| p.name == plane_number) {
                update_plane(plane);
            }
        }

        if let Some(plane) = self.planes.iter_mut().find(|p| p.name == plane_number) {
            println!("moviendo avion: {}", plane_number);
            update_plane(plane);
        }
    }
    /// Update the status of the plane
    // pub fn update_plane_status(&mut self, plane_number: &str, status: &str) {
    //     self.airports.iter_mut().for_each(|airport| {
    //         airport.planes.iter_mut().for_each(|plane| {
    //             if plane.name == plane_number {
    //                 plane.change_status(status.to_string());
    //                 let info = plane.information.clone();
    //                 let new_info = info.replace(
    //                     &format!("status: {}", plane.return_last_status()),
    //                     &format!("status: {}", status),
    //                 );
    //                 plane.information = new_info;
    //             }
    //         });
    //     });

    //     self.airports_destiny
    //         .iter_mut()
    //         .for_each(|airport_destiny| {
    //             airport_destiny.planes.iter_mut().for_each(|plane| {
    //                 if plane.name == plane_number {
    //                     plane.change_status(status.to_string());
    //                     let info = plane.information.clone();
    //                     let new_info = info.replace(
    //                         &format!("status: {}", plane.return_last_status()),
    //                         &format!("status: {}", status),
    //                     );
    //                     plane.information = new_info;
    //                 }
    //             });
    //         });
    //     if let Some(plane) = self.planes.iter_mut().find(|p| p.name == plane_number) {
    //         plane.change_status(status.to_string());
    //         let info = plane.information.clone();
    //         let new_info = info.replace(
    //             &format!("status: {}", plane.return_last_status()),
    //             &format!("status: {}", status),
    //         );
    //         plane.information = new_info;
    //     }
    // }

    pub fn update_plane_status(&mut self, plane_number: &str, status: &str) {
        Self::update_status_in_airports(&mut self.airports, plane_number, status);
        Self::update_status_in_airports(&mut self.airports_destiny, plane_number, status);
        Self::update_status_in_planes(&mut self.planes, plane_number, status);
    }


    fn update_status_in_airports(airports: &mut [Airport], plane_number: &str, status: &str) {
        airports.iter_mut().for_each(|airport| {
            airport.planes.iter_mut().for_each(|plane| {
                if plane.name == plane_number {
                    plane.change_status(status.to_string());
                    let info = plane.information.clone();
                    let new_info = info.replace(
                        &format!("status: {}", plane.return_last_status()),
                        &format!("status: {}", status),
                    );
                    plane.information = new_info;
                }
            });
        });
    }

    fn update_status_in_planes(planes: &mut [Plane], plane_number: &str, status: &str) {
        if let Some(plane) = planes.iter_mut().find(|p| p.name == plane_number) {
            plane.change_status(status.to_string());
            let info = plane.information.clone();
            let new_info = info.replace(
                &format!("status: {}", plane.return_last_status()),
                &format!("status: {}", status),
            );
            plane.information = new_info;
        }
    }
}

impl Default for State {
    fn default() -> Self {
        Self::new_airports_origin()
    }
}
