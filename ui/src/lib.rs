mod airport;
mod buttons;
mod icons;
pub mod logic;
mod plane;
mod plugins;
mod provide_carto;

const BASE_IP_ADDRESS: &str = "127.0.0.1";

use std::{
    collections::HashMap, fs::File, io::{self, BufRead, BufReader, Read}, net::{TcpListener, TcpStream}, sync::{mpsc::{Receiver, Sender}, Arc, Mutex}, thread::{self, JoinHandle}, time::Duration
};
use lib::crypto::{decrypt_message, encrypt_message};
use lib::configuration::Configuration;

use crate::plugins::ClickWatcher;
use airport::Airport;
use buttons::{NewFlight, NewFlightTracked};
use egui::{Color32, Context, Ui};
use lib::threadpool::ThreadPool;
use logic::{state::State, command::Command};
use plane::Plane;
use provide_carto::CartoMap;
use std::io::Write;
use walkers::{HttpOptions, Map, MapMemory, Tiles, TilesManager};
pub enum List {
    Airports,
    AirportsDestiny,
    Planes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Provider {
    OpenStreetMap,
    Geoportal,
    CartoMaps,
}

fn http_options() -> HttpOptions {
    HttpOptions {
        cache: if cfg!(target_os = "android") || std::env::var("NO_HTTP_CACHE").is_ok() {
            None
        } else {
            Some(".cache".into())
        },
        ..Default::default()
    }
}

fn map_style(context: Context) -> HashMap<Provider, Box<dyn TilesManager + Send>> {
    let mut providers: HashMap<Provider, Box<dyn TilesManager + Send>> = HashMap::default();

    providers.insert(
        Provider::CartoMaps,
        Box::new(Tiles::with_options(
            CartoMap {},
            http_options(),
            context.to_owned(),
        )),
    );

    providers
}

pub struct Aplication {
    options_map: HashMap<Provider, Box<dyn TilesManager + Send>>,
    chosen_style_map: Provider,
    memory_map: MapMemory,
    clicks: ClickWatcher,
    state: Arc<Mutex<State>>,
    receive_state: Receiver<State>,
    send_command: Sender<Command>,
    list: List,
    selected_airport: Option<Airport>,
    configuration: Configuration,
    open_popup_date: bool,
    open_popup_update: bool,
    show_plane_info: Option<String>,
    airport_date: String,
    plane_name: String,
    new_status: String,
    name_airport: String,
}
impl Aplication {
    pub fn new(receive_state: Receiver<State>, send_command: Sender<Command>, context: Context) -> Self {
        egui_extras::install_image_loaders(&context);
        let state = Arc::new(Mutex::new(State::new_airports_origin()));

        // Simplificar el inicio del servidor
        let state_clone = Arc::clone(&state);
        if let Err(e) = start_listening_client(state_clone) {
            eprintln!("Error starting server: {}", e);
        }

        // 2. Cargar aviones iniciales
        if let Err(e) = read_airports_ask_for_planes("2024-10-28".to_string()) {
            eprintln!("Error loading initial planes: {}", e);
        }
        
        // 3. Esperar un momento para que se procesen las respuestas
        thread::sleep(Duration::from_secs(1));
        if let Err(e ) =ask_posistion_plane(){
            println!("Error al leer el archivo de seguimiento de vuelos {}", e);
        }

        Self {
            options_map: map_style(context.to_owned()),
            chosen_style_map: Provider::CartoMaps,
            memory_map: MapMemory::default(),
            clicks: Default::default(),
            state,
            receive_state,
            send_command,
            list: List::Airports,
            selected_airport: None,
            configuration: Configuration::from_argv().unwrap_or_default(),
            open_popup_date: false,
            open_popup_update: false,
            airport_date: "2024-10-28".to_string(),
            show_plane_info: None,
            plane_name: "".to_string(),
            new_status: "".to_string(),
            name_airport: "".to_string(),

            
        }
    }

    fn show_authentication(&mut self, ui: &mut egui::Ui) -> io::Result<()> {
        egui::Window::new("Sign in")
            .collapsible(false)
            .movable(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0., 0.])
            .show(ui.ctx(), |ui| -> io::Result<()> {
                let mut user = self
                    .configuration
                    .get::<String>("user")
                    .unwrap_or("".to_string());
                let mut password = self
                    .configuration
                    .get::<String>("password")
                    .unwrap_or("".to_string());
                let mut ip_address = self
                    .configuration
                    .get::<String>("ip_address")
                    .unwrap_or(BASE_IP_ADDRESS.to_string());
                let mut port = self
                    .configuration
                    .get::<String>("port")
                    .unwrap_or("8002".to_string());

                ui.label("User");
                ui.add_sized([350., 20.], |ui: &mut Ui| {
                    ui.text_edit_singleline(&mut user)
                });

                ui.label("Password");
                ui.add_sized([350., 20.], |ui: &mut Ui| {
                    ui.text_edit_singleline(&mut password)
                });

                ui.label("IP_address");
                ui.add_sized([350., 20.], |ui: &mut Ui| {
                    ui.text_edit_singleline(&mut ip_address)
                });

                ui.label("Port");
                ui.add_sized([350., 20.], |ui: &mut Ui| {
                    ui.text_edit_singleline(&mut port)
                });

                self.configuration.set("user", user);
                self.configuration.set("password", password);
                self.configuration.set("ip_address", ip_address);
                self.configuration.set("port", port);

                if let Some(error) = self.state.lock().unwrap().error_message.as_ref() {
                    if !error.is_empty() {
                        ui.label(
                            egui::RichText::new(error)
                                .heading()
                                .color(egui::Color32::from_rgb(255, 40, 40)),
                        );
                    }
                }

                if ui
                    .add_sized([350., 40.], egui::Button::new("Connect"))
                    .clicked()
                {
                    Command::configure(&self.send_command, self.configuration.clone());
                }

                Ok(())
            });

        Ok(())
    }

    fn show_application(&mut self, ui: &mut Ui) {
        // Obtener el estado bloqueado una vez al inicio de la actualización
        let state_guard = self.state.lock().expect("Failed to lock state").clone();

        let initial_position: walkers::Position = icons::obelisco();

        let map: &mut (dyn TilesManager + Send) = self
            .options_map
            .get_mut(&self.chosen_style_map)
            .unwrap()
            .as_mut();

        let showing_map: Map<'_, '_, '_> =
            Map::new(Some(map), &mut self.memory_map, initial_position);

        let final_map: Map<'_, '_, '_> = showing_map
            .with_plugin(plugins::show_planes(&state_guard.planes))
            .with_plugin(plugins::show_airports(&state_guard.airports))
            .with_plugin(plugins::show_airports_destiny(
                &state_guard.airports_destiny,
            ))
            .with_plugin(&mut self.clicks);

        // Draw the map widget.
        ui.add(final_map);
        // Draw utility windows.
        {
            use buttons::*;

            zoom(ui, &mut self.memory_map);
            go_to_initial_position(ui, &mut self.memory_map);
            self.clicks.show_position(ui);
        }

        list(ui, self);

        // Usar los métodos del state mientras tenemos el lock
        match self.list {
            List::Airports => list_airports(ui, &state_guard.airports(), self),
            List::AirportsDestiny => {
                list_airports_destiny(ui, &state_guard.airports_destiny(), self)
            }
            List::Planes => list_planes_of_airport(ui, &state_guard.planes(), self),
        }
    }
}

fn list(ui: &mut Ui, aplication: &mut Aplication) {
    use std::cell::RefCell;
    thread_local! {
        static SHOW_INSERT_DIALOG: RefCell<bool> = const { RefCell::new(false) };
        static NEW_FLIGHT: RefCell<Option<NewFlight>> = const { RefCell::new(None) };
        static NEW_FLIGHT_TRACKED: RefCell<Option<NewFlightTracked>> = const { RefCell::new(None) };
        static SHOW_INSERT_DIALOG_TRACKED: RefCell<bool> = const { RefCell::new(false) };

    }
    NEW_FLIGHT_TRACKED.with(|flight_tracked| {
        if flight_tracked.borrow().is_none() {
            *flight_tracked.borrow_mut() = Some(NewFlightTracked::default());
        }
    });
    NEW_FLIGHT.with(|flight| {
        if flight.borrow().is_none() {
            *flight.borrow_mut() = Some(NewFlight::default());
        }
    });
    egui::Window::new("📝")
        .collapsible(false)
        .movable(true)
        .resizable(true)
        .collapsible(true)
        .anchor(egui::Align2::CENTER_BOTTOM, [-10., -10.])
        .show(ui.ctx(), |ui| {
            egui::ScrollArea::horizontal().show(ui, |ui| {
                ui.horizontal(|ui| {
                    if ui.button("Airports_Origin").clicked() {
                        aplication.list = List::Airports;
                    }
                    if ui.button("Airports_Destiny").clicked() {
                        aplication.list = List::AirportsDestiny;
                    }
                    if ui.button("New Plane").clicked() {
                        SHOW_INSERT_DIALOG.with(|show| {
                            *show.borrow_mut() = true;
                        });
                    }
                    if ui.button("New Plane Tracked").clicked() {
                        SHOW_INSERT_DIALOG_TRACKED.with(|show| {
                            *show.borrow_mut() = true;
                        });
                    }
                    if ui.button("Select Date").clicked(){
                       aplication.open_popup_date = true;
                    }
                    if ui.button("Change status").clicked(){
                        aplication.open_popup_update = true;
                     }
                });
            });
            NEW_FLIGHT.with(|flight| {
                let mut flight = flight.borrow_mut();
                if let Some(new_flight) = flight.as_mut() {
                    SHOW_INSERT_DIALOG.with(|show| {
                        let mut show = show.borrow_mut();
                        if let Some(submitted_flight) = buttons::insert_flight_dialog(ui, &mut show, new_flight) {
                            let query = format!(
                                "INSERT INTO estadoVuelos (flight_number, status, origin, destiny, date) VALUES ('{}', '{}', '{}', '{}', '{}');",
                                submitted_flight.flight_number,
                                submitted_flight.status,
                                submitted_flight.origin,
                                submitted_flight.destiny,
                                submitted_flight.date
                            );
                            if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                                let encrypted_query = encrypt_message(query.as_str());

                                if let Err(e) = stream.write_all(&encrypted_query) {
                                    eprintln!("Error sending query: {}", e);
                                }
                                if let Err(e) = stream.flush() {
                                    eprintln!("Error flushing stream: {}", e);
                                }
                            }
                            // reseteamos el formulario
                            *new_flight = NewFlight::default();
                        }
                    });
                }
            });
            // INSERT INTO seguimientoVuelos (flight_number, fuel, speed, coordenates, origin, destiny, date) 
            //  VALUES ('OO615', 100, 800, '0.0:0.0', 'Oslo', 'Singapore', '2024-10-28')
            NEW_FLIGHT_TRACKED.with(|flight_tracked| {
                let mut flight_tracked = flight_tracked.borrow_mut();
                if let Some(new_flight_tracked) = flight_tracked.as_mut() {
                    SHOW_INSERT_DIALOG_TRACKED.with(|show| {
                        let mut show = show.borrow_mut();
                        if let Some(submitted_flight) = buttons::insert_tracked_flight(ui, &mut show, new_flight_tracked) {
                            let query = format!(
                                "INSERT INTO seguimientoVuelos (flight_number, fuel, speed, coordenates, origin, destiny, date)  VALUES ('{}', {}, {}, '{}', '{}', '{}','{}');",
                                submitted_flight.flight_number,
                                submitted_flight.fuel,
                                submitted_flight.speed,
                                submitted_flight.coordenates,
                                submitted_flight.origin,
                                submitted_flight.destiny,
                                submitted_flight.date,

                            );
                            aplication.state.lock().unwrap().add_plane_to_airport(
                            &submitted_flight.origin,
                            &submitted_flight.destiny,
                            &submitted_flight.flight_number,
                            "In Flight",
                            &submitted_flight.date
                            ).ok();
                            let parts = vec![
                                submitted_flight.flight_number.as_str(),
                                submitted_flight.fuel.as_str(),
                                submitted_flight.speed.as_str(),
                                submitted_flight.coordenates.as_str(),
                                submitted_flight.origin.as_str(),
                                submitted_flight.destiny.as_str(),
                                submitted_flight.date.as_str()
                            ];
                            aplication.state.lock().unwrap().info_plane(parts);
                            if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                                let encrypted_query = encrypt_message(query.as_str());
                                if let Err(e) = stream.write_all(&encrypted_query) {
                                    eprintln!("Error sending query: {}", e);
                                }
                                if let Err(e) = stream.flush() {
                                    eprintln!("Error flushing stream: {}", e);
                                }
                            }

                            // reseteamos el formulario
                            *new_flight_tracked = NewFlightTracked::default();
                        }
                    });
                }
            });
            if aplication.open_popup_update {
                let result = buttons::change_status(ui, &mut aplication.open_popup_update,&mut aplication.plane_name,
                    &mut aplication.new_status,
                    &mut aplication.name_airport,&mut aplication.airport_date
                );
                if !result.is_empty() {
                    aplication.state.lock().unwrap().update_plane_status(aplication.plane_name.as_str(), aplication.new_status.as_str());
                    update_status(result);
                    aplication.open_popup_update = false;
                    aplication.plane_name = "".to_string();
                    aplication.new_status = "".to_string();
                    aplication.airport_date = "2024-10-28".to_string();
                }
            }
            buttons::insert_date(ui, &mut aplication.open_popup_date, &mut aplication.airport_date);
        });
}
fn update_status(query: String) {
    println!("SE ENVIO LA QUERY {}", query);
    if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
        let encrypted_query = encrypt_message(query.as_str());

        if let Err(e) = stream.write_all(&encrypted_query) {
            eprintln!("Error sending query: {}", e);
        }
        if let Err(e) = stream.flush() {
            eprintln!("Error flushing stream: {}", e);
        }
    }
}
fn list_planes_of_airport(ui: &mut Ui, planes: &[Plane], aplication: &mut Aplication) {
    if !planes.is_empty() {
        egui::Window::new("Lista de aviones")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::LEFT_TOP, [-10., 10.])
            .show(ui.ctx(), |ui| {
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for plane in planes {
                        if plane.get_date() == aplication.airport_date {
                            let name = format!("{}: {}", plane.icon, plane.name);

                            ui.scope(|ui| {
                                ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
                                    Color32::TRANSPARENT;
                                if ui
                                    .add_sized([350., 40.], |ui: &mut Ui| ui.button(name))
                                    .clicked()
                                {
                                    aplication.memory_map.center_at(plane.position);
                                    aplication.show_plane_info = Some(plane.information.clone());
                                }
                            });
                        }
                    }
                });
            });
        if let Some(info) = &aplication.show_plane_info.clone() {
            egui::Window::new("Plane Information")
                .collapsible(false)
                .resizable(true)
                .anchor(egui::Align2::LEFT_CENTER, [0.0, 0.0])
                .show(ui.ctx(), |ui| {
                    ui.label(info);
                    if ui.button("Close").clicked() {
                        aplication.show_plane_info = None;
                    }
                });
        }
    }
}

fn list_airports(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
    if !airports.is_empty() {
        egui::Window::new("Lista de aeropuertos origen")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::RIGHT_TOP, [-10., 10.])
            .show(ui.ctx(), |ui| {
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for airport in airports {
                        let name = format!("{}: {}", airport.icon, airport.name);

                        ui.push_id(airport.name.clone(), |ui| {
                            ui.scope(|ui| {
                                ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
                                    Color32::TRANSPARENT;
                                if ui
                                    .add_sized([250., 50.], |ui: &mut Ui| ui.button(name))
                                    .clicked()
                                {
                                    application.memory_map.center_at(airport.position);
                                    application.selected_airport = Some(airport.clone());
                                    let query = format!(
                                        "SELECT * FROM estadoVuelos WHERE origin = '{}' AND date = '{}';",
                                        airport.name, application.airport_date
                                    );
                                    if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                                        let encrypted_query = encrypt_message(query.as_str());
                                        if let Err(e) = stream.write_all(&encrypted_query) {
                                            eprintln!("Error sending query: {}", e);
                                        }
                                        if let Err(e) = stream.flush() {
                                            eprintln!("Error flushing stream: {}", e);
                                        }
                                    }
                                }
                            });
                        });
                    }
                });
            });
    }

    if let Some(selected_airport) = &application.selected_airport.clone() {
        list_planes_of_airport(ui, &selected_airport.planes, application);
    }
}

fn list_airports_destiny(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
    if !airports.is_empty() {
        egui::Window::new("Lista de aeropuertos destino")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::RIGHT_CENTER, [-10., 10.])
            .show(ui.ctx(), |ui| {
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for airport in airports {
                        let name = format!("{}: {}", airport.icon, airport.name);

                        ui.push_id(airport.name.clone(), |ui| {
                            ui.scope(|ui| {
                                ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
                                    Color32::TRANSPARENT;
                                if ui
                                    .add_sized([250., 50.], |ui: &mut Ui| ui.button(name))
                                    .clicked()
                                {
                                    application.memory_map.center_at(airport.position);
                                    application.selected_airport = Some(airport.clone());
                                    let query = format!(
                                        "SELECT * FROM estadoVuelos WHERE destiny = '{}' AND date = '{}';",
                                        airport.name, application.airport_date
                                    );
                                    if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                                        let encrypted_query = encrypt_message(query.as_str());

                                        if let Err(e) = stream.write_all(&encrypted_query) {
                                            eprintln!("Error sending query: {}", e);
                                        }
                                        if let Err(e) = stream.flush() {
                                            eprintln!("Error flushing stream: {}", e);
                                        }
                                    }
                                }
                            });
                        });
                    }
                });
            });
    }
    if let Some(selected_airport) = &application.selected_airport.clone() {
        list_planes_of_airport(ui, &selected_airport.planes, application);
    }
}
// fn ask_posistion_plane() -> io::Result<JoinHandle<()>> {
//     let pool = ThreadPool::new(5);
//     Ok(thread::spawn(move || {
//         loop {
//             match File::open("../files/seguimientoVuelos.txt") {
//                 Ok(file) => {
//                     let reader = BufReader::new(file);
//                     let lines: Vec<String> = reader.lines()
//                         .map_while(Result::ok)
//                         .collect();
//                     // Procesar queries en paralelo
//                     for line in lines {
//                         pool.execute(move || {
//                             let query = format!(
//                                 "SELECT * FROM seguimientoVuelos WHERE flight_number = '{}'",
//                                 line
//                             );
//                             if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
//                                 let encrypted_query = encrypt_message(query.as_str());
//                                 //let query_with_newline = format!("{}\n", query);
//                                 if let Err(e) = stream.write_all(&encrypted_query) {
//                                     eprintln!("Error sending query: {}", e);
//                                 }
//                                 if let Err(e) = stream.flush() {
//                                     eprintln!("Error flushing stream: {}", e);
//                                 }
//                             }
//                         });
//                         //ver tema del tiempo, tiene que estar a la par
//                         //del thread pool, si lo pongo en 1 segundo lo hace secuencial
//                         //thread::sleep(Duration::from_secs(1));
//                     }
//                 }
//                 Err(e) => eprintln!("Error leyendo archivo: {}", e),
//             }
//             thread::sleep(Duration::from_secs(2));
//         }
//     }))
// }

fn ask_posistion_plane() -> io::Result<JoinHandle<()>> {
    Ok(thread::spawn(move || loop {
        let file = File::open("../files/seguimientoVuelos.txt")
            .unwrap_or_else(|_| panic!("Error opening file seguimientos vuelos"));
        let reader = BufReader::new(file);

        for line in reader.lines() {
            let line = line.expect("failed to read the line");
            let query = format!(
                "SELECT * FROM seguimientoVuelos WHERE flight_number = '{}'",
                line
            );

            if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                let encrypted_query = encrypt_message(query.as_str());

                if let Err(e) = stream.write_all(&encrypted_query) {
                    eprintln!("Error sending query: {}", e);
                }
                if let Err(e) = stream.flush() {
                    eprintln!("Error flushing stream: {}", e);
                }
            }
            thread::sleep(Duration::from_secs(1));
        }

        thread::sleep(Duration::from_millis(100));
    }))
}
//DELETE * FROM estadoVuelos
//DELETE FROM seguimientoVuelos WHERE flight_number = 'BB202';

fn split_merged_records(message: &str) -> Vec<String> {
    //  dividir por saltos de linea para separar registros
    message
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            if line.contains("Error") {
                return String::new();
            }
            line.trim().to_string()
        })
        .filter(|s| !s.is_empty())
        .collect()
}

fn start_listening_client(state: Arc<Mutex<State>>) -> io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind("127.0.0.1:9020")?;
    println!("UI Server listening on port 9020");
    let pool = ThreadPool::new(5);

    Ok(thread::spawn(move || {
        if let Ok(stream) = listener.accept() {
            let (mut stream, addr) = stream;
            println!("Client connection accepted from: {}", addr);
            let state = Arc::clone(&state);
            let mut buffer = [0u8; 1024];

            loop {
                match stream.read(&mut buffer) {
                    Ok(0) => {
                        println!("Client disconnected");
                        break;
                    }
                    Ok(n) => {
                        let encrypted_data = &buffer[..n];
                        let decrypted_message = decrypt_message(encrypted_data);

                        if !decrypted_message.is_empty() {
                            let records = split_merged_records(&decrypted_message);

                            for record in records {
                                let parts: Vec<&str> = record.split(',').collect();
                                if parts.len() >= 2 {
                                    let parts_owned: Vec<String> =
                                        parts.iter().map(|&s| s.trim().to_string()).collect();
                                    let state = Arc::clone(&state);

                                    pool.execute(move || {
                                        let parts_ref: Vec<&str> =
                                            parts_owned.iter().map(|s| s.as_str()).collect();
                                        parse_response_and_add_plane(parts_ref, &state);
                                    });
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("Error reading from client: {}", e);
                        if e.kind() == io::ErrorKind::WouldBlock {
                            continue;
                        }
                        break;
                    }
                }
            }
        }
    }))
}

fn parse_response_and_add_plane(parts: Vec<&str>, state: &Arc<Mutex<State>>) {
    if parts.len() == 6 {
        let plane_name = parts[0];
        println!("AVION QUE PROCESOS {}", plane_name);
        let status_plane: &str = parts[1].trim();
        let airport_origin_name = parts[2].trim();
        let airport_destiny_name = parts[3].trim();
        let plane_date = parts[4].trim();
        if let Ok(mut state) = state.lock() {
            match state.add_plane_to_airport(
                airport_origin_name,
                airport_destiny_name,
                plane_name,
                status_plane,
                plane_date,
            ) {
                Ok(_) => println!(
                    "Avión {} agregado exitosamente al aeropuerto {} y en {}",
                    plane_name, airport_origin_name, airport_destiny_name
                ),
                Err(e) => eprintln!("Error al agregar el avión: {}", e),
            }
        }
    } else if let Ok(mut state) = state.lock() {
        state.info_plane(parts);
    }
}
fn read_airports_ask_for_planes(airport_date: String) -> io::Result<()> {
    let file = File::open("src/logic/airports_news/airportOrigin.txt")?;
    let reader = BufReader::new(file);
    let pool = ThreadPool::new(4);

    // Recolectar  líneas
    let lines: Vec<String> = reader.lines().map_while(Result::ok).collect();

    // Procesar queries
    for line in lines {
        let date = airport_date.clone();
        pool.execute(move || {
            let parts: Vec<&str> = line.split(',').collect();
            let query = format!(
                "SELECT * FROM estadoVuelos WHERE origin = '{}' AND date = '{}';",
                parts[0], date
            );
            if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                let encrypted_query = encrypt_message(query.as_str());

                if let Err(e) = stream.write_all(&encrypted_query) {
                    eprintln!("Error sending query: {}", e);
                }
                if let Err(e) = stream.flush() {
                    eprintln!("Error flushing stream: {}", e);
                }
            }
        });
        thread::sleep(Duration::from_millis(400));
    }

    // Esperar a que terminen todas las queries
    thread::sleep(Duration::from_secs(1));
    Ok(())
}


impl eframe::App for Aplication {
    fn update(&mut self, context: &egui::Context, _frame: &mut eframe::Frame) {
        let frame: egui::Frame = egui::Frame {
            fill: context.style().visuals.panel_fill,
            ..Default::default()
        };

        if let Ok(new_state) = self.receive_state.try_recv() {
            if let Ok(mut state) = self.state.lock() {
                *state = new_state;
            }
        }

        egui::CentralPanel::default()
            .frame(frame)
            .show(context, |ui| {
                if !self.state.lock().unwrap().connected {
                    let _ = self.show_authentication(ui);
                } else {
                    self.show_application(ui);
                }

                egui::Context::request_repaint(context)
            });
    }
}