//! Module that contains the main logic of the UI
//! it send command to the client and receive the response
mod airport;
mod buttons;
mod icons;
pub mod logic;
mod plane;
mod plugins;
mod provide_carto;

use lib::{
    crypto::{decrypt_message, encrypt_message},
    flight_selecter::start_flight_queries,
};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufRead, BufReader, Read},
    net::{TcpListener, TcpStream},
    sync::{mpsc::Receiver, Arc, Mutex},
    thread::{self, JoinHandle},
    time::Duration,
};

use crate::plugins::ClickWatcher;
use airport::Airport;
use buttons::{NewFlight, NewFlightTracked};
use egui::{Color32, Context, Ui};
use lib::threadpool::ThreadPool;
use logic::state::State;
use plane::Plane;
use provide_carto::CartoMap;
use std::io::Write;
use walkers::{HttpOptions, Map, MapMemory, Tiles, TilesManager};
/// Enum of the list of objects to show
pub enum List {
    Airports,
    AirportsDestiny,
    Planes,
}

/// Enum of the map providers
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

/// Struct that contains the Aplication
pub struct Aplication {
    options_map: HashMap<Provider, Box<dyn TilesManager + Send>>,
    chosen_style_map: Provider,
    memory_map: MapMemory,
    clicks: ClickWatcher,
    state: Arc<Mutex<State>>,
    receive_state: Receiver<State>,
    list: List,
    selected_airport: Option<Airport>,
    open_popup_date: bool,
    open_popup_update: bool,
    show_plane_info: Option<String>,
    airport_date: String,
    plane_name: String,
    new_status: String,
    name_airport: String,
    permission: String,
}
impl Aplication {
    /// Create a new Aplication, load the the image ui, listen to the client
    /// ask for the plane for each ariport and start the thread to ask for the position of the plane
    pub fn new(receive_state: Receiver<State>, context: Context, permission: String) -> Self {
        egui_extras::install_image_loaders(&context);
        let state = Arc::new(Mutex::new(State::new_airports_origin()));

        let state_clone = Arc::clone(&state);
        if let Err(e) = start_listening_client(state_clone) {
            eprintln!("Error starting server: {}", e);
        }

        if let Err(e) = read_airports_ask_for_planes("2024-10-28".to_string()) {
            eprintln!("Error loading initial planes: {}", e);
        }

        thread::sleep(Duration::from_secs(1));
        if let Err(e) = ask_posistion_plane() {
            println!("Error al leer el archivo de seguimiento de vuelos {}", e);
        }

        Self {
            options_map: map_style(context.to_owned()),
            chosen_style_map: Provider::CartoMaps,
            memory_map: MapMemory::default(),
            clicks: Default::default(),
            state,
            receive_state,
            list: List::Airports,
            selected_airport: None,
            open_popup_date: false,
            open_popup_update: false,
            airport_date: "2024-10-28".to_string(),
            show_plane_info: None,
            plane_name: "".to_string(),
            new_status: "".to_string(),
            name_airport: "".to_string(),
            permission,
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
                    if aplication.permission == "write" {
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
                    }
                    if aplication.permission == "read"{
                        if ui.button("Airports_Origin").clicked() {
                            aplication.list = List::Airports;
                        }
                        if ui.button("Airports_Destiny").clicked() {
                            aplication.list = List::AirportsDestiny;
                        }
                        if ui.button("Select Date").clicked(){
                            aplication.open_popup_date = true;
                         }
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

            NEW_FLIGHT_TRACKED.with(|flight_tracked| {
                let mut flight_tracked = flight_tracked.borrow_mut();
                if let Some(new_flight_tracked) = flight_tracked.as_mut() {
                    SHOW_INSERT_DIALOG_TRACKED.with(|show| {
                        let mut show = show.borrow_mut();
                        if let Some(submitted_flight) = buttons::insert_tracked_flight(ui, &mut show, new_flight_tracked) {
                            let query = format!(
                                "INSERT INTO seguimientoVuelos (flight_number, fuel, speed, coordenates, origin, destiny, date) VALUES ('{}', {}, {}, '{}', '{}', '{}','{}');",
                                submitted_flight.flight_number,
                                submitted_flight.fuel,
                                submitted_flight.speed,
                                submitted_flight.coordenates,
                                submitted_flight.origin,
                                submitted_flight.destiny,
                                submitted_flight.date,
                            );
        
                            // Replace unwrap with proper error handling
                            if let Err(e) = aplication.state.lock().map_err(|e| {
                                eprintln!("Failed to lock state: {}", e);
                            }).and_then(|mut state| {
                                state.add_plane_to_airport(
                                    &submitted_flight.origin,
                                    &submitted_flight.destiny,
                                    &submitted_flight.flight_number,
                                    "In Flight",
                                    &submitted_flight.date
                                ).map_err(|e| {
                                    eprintln!("Failed to add plane to airport: {}", e);
                                })
                            }) {
                                eprintln!("Error updating state: {:?}", e);
                            }
        
                            let parts = vec![
                                submitted_flight.flight_number.as_str(),
                                submitted_flight.fuel.as_str(),
                                submitted_flight.speed.as_str(),
                                submitted_flight.coordenates.as_str(),
                                submitted_flight.origin.as_str(),
                                submitted_flight.destiny.as_str(),
                                submitted_flight.date.as_str()
                            ];
        
                            // Replace unwrap with proper error handling
                            if let Err(e) = aplication.state.lock().map_err(|e| {
                                eprintln!("Failed to lock state: {}", e);
                            }).map(|mut state| {
                                state.info_plane(parts);
                            }) {
                                eprintln!("Error updating plane info: {:?}", e);
                            }
        
                            if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
                                let encrypted_query = encrypt_message(query.as_str());
                                if let Err(e) = stream.write_all(&encrypted_query) {
                                    eprintln!("Error sending query: {}", e);
                                }
                                if let Err(e) = stream.flush() {
                                    eprintln!("Error flushing stream: {}", e);
                                }
                            }
        
                            *new_flight_tracked = NewFlightTracked::default();
                        }
                    });
                }
            });
        
            if aplication.open_popup_update {
                let result = buttons::change_status(
                    ui,
                    &mut aplication.open_popup_update,
                    &mut aplication.plane_name,
                    &mut aplication.new_status,
                    &mut aplication.name_airport,
                    &mut aplication.airport_date
                );
                if !result.is_empty() {
                    // Replace unwrap with proper error handling
                    if let Err(e) = aplication.state.lock().map_err(|e| {
                        eprintln!("Failed to lock state: {}", e);
                    }).map(|mut state| {
                        state.update_plane_status(
                            aplication.plane_name.as_str(),
                            aplication.new_status.as_str()
                        );
                    }) {
                        eprintln!("Error updating plane status: {:?}", e);
                    }
        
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
// fn list_planes_of_airport(ui: &mut Ui, planes: &[Plane], aplication: &mut Aplication) {
//     if !planes.is_empty() {
//         egui::Window::new("Lista de aviones")
//             .collapsible(false)
//             .movable(true)
//             .resizable(true)
//             .collapsible(true)
//             .anchor(egui::Align2::LEFT_TOP, [-10., 10.])
//             .show(ui.ctx(), |ui| {
//                 egui::ScrollArea::vertical().show(ui, |ui| {
//                     for plane in planes {
//                         if plane.get_date() == aplication.airport_date {
//                             let name = format!("{}: {}", plane.icon, plane.name);

//                             ui.scope(|ui| {
//                                 ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
//                                     Color32::TRANSPARENT;
//                                 if ui
//                                     .add_sized([350., 40.], |ui: &mut Ui| ui.button(name))
//                                     .clicked()
//                                 {
//                                     aplication.memory_map.center_at(plane.position);
//                                     aplication.show_plane_info = Some(plane.information.clone());
//                                 }
//                             });
//                         }
//                     }
//                 });
//             });
//         if let Some(info) = &aplication.show_plane_info.clone() {
//             egui::Window::new("Plane Information")
//                 .collapsible(false)
//                 .resizable(true)
//                 .anchor(egui::Align2::LEFT_CENTER, [0.0, 0.0])
//                 .show(ui.ctx(), |ui| {
//                     ui.label(info);
//                     if ui.button("Close").clicked() {
//                         aplication.show_plane_info = None;
//                     }
//                 });
//         }
//     }
// }
fn list_planes_of_airport(ui: &mut Ui, planes: &[Plane], aplication: &mut Aplication) {
    if !planes.is_empty() {
        egui::Window::new("Lista de aviones")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::LEFT_TOP, [-10., 10.])
            .show(ui.ctx(), |ui| {
                show_planes_list(ui, planes, aplication);
            });
        show_plane_info(ui, aplication);
    }
}

fn show_planes_list(ui: &mut Ui, planes: &[Plane], aplication: &mut Aplication) {
    egui::ScrollArea::vertical().show(ui, |ui| {
        for plane in planes {
            if plane.get_date() == aplication.airport_date {
                let name = format!("{}: {}", plane.icon, plane.name);

                ui.scope(|ui| {
                    ui.style_mut().visuals.widgets.inactive.weak_bg_fill = Color32::TRANSPARENT;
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
}

fn show_plane_info(ui: &mut Ui, aplication: &mut Aplication) {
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

// fn list_airports(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
//     if !airports.is_empty() {
//         egui::Window::new("Lista de aeropuertos origen")
//             .collapsible(false)
//             .movable(true)
//             .resizable(true)
//             .collapsible(true)
//             .anchor(egui::Align2::RIGHT_TOP, [-10., 10.])
//             .show(ui.ctx(), |ui| {
//                 egui::ScrollArea::vertical().show(ui, |ui| {
//                     for airport in airports {
//                         let name = format!("{}: {}", airport.icon, airport.name);

//                         ui.push_id(airport.name.clone(), |ui| {
//                             ui.scope(|ui| {
//                                 ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
//                                     Color32::TRANSPARENT;
//                                 if ui
//                                     .add_sized([250., 50.], |ui: &mut Ui| ui.button(name))
//                                     .clicked()
//                                 {
//                                     application.memory_map.center_at(airport.position);
//                                     application.selected_airport = Some(airport.clone());
//                                     let query = format!(
//                                         "SELECT * FROM estadoVuelos WHERE origin = '{}' AND date = '{}';",
//                                         airport.name, application.airport_date
//                                     );
//                                     if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
//                                         let encrypted_query = encrypt_message(query.as_str());
//                                         if let Err(e) = stream.write_all(&encrypted_query) {
//                                             eprintln!("Error sending query: {}", e);
//                                         }
//                                         if let Err(e) = stream.flush() {
//                                             eprintln!("Error flushing stream: {}", e);
//                                         }
//                                     }
//                                 }
//                             });
//                         });
//                     }
//                 });
//             });
//     }

//     if let Some(selected_airport) = &application.selected_airport.clone() {
//         list_planes_of_airport(ui, &selected_airport.planes, application);
//     }
// }

fn list_airports(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
    if !airports.is_empty() {
        egui::Window::new("Lista de aeropuertos origen")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::RIGHT_TOP, [-10., 10.])
            .show(ui.ctx(), |ui| {
                show_airports_list(ui, airports, application);
            });
    }

    if let Some(selected_airport) = &application.selected_airport.clone() {
        list_planes_of_airport(ui, &selected_airport.planes, application);
    }
}

fn show_airports_list(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
    egui::ScrollArea::vertical().show(ui, |ui| {
        for airport in airports {
            let name = format!("{}: {}", airport.icon, airport.name);

            ui.push_id(airport.name.clone(), |ui| {
                ui.scope(|ui| {
                    ui.style_mut().visuals.widgets.inactive.weak_bg_fill = Color32::TRANSPARENT;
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
}

// fn list_airports_destiny(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
//     if !airports.is_empty() {
//         egui::Window::new("Lista de aeropuertos destino")
//             .collapsible(false)
//             .movable(true)
//             .resizable(true)
//             .collapsible(true)
//             .anchor(egui::Align2::RIGHT_CENTER, [-10., 10.])
//             .show(ui.ctx(), |ui| {
//                 egui::ScrollArea::vertical().show(ui, |ui| {
//                     for airport in airports {
//                         let name = format!("{}: {}", airport.icon, airport.name);

//                         ui.push_id(airport.name.clone(), |ui| {
//                             ui.scope(|ui| {
//                                 ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
//                                     Color32::TRANSPARENT;
//                                 if ui
//                                     .add_sized([250., 50.], |ui: &mut Ui| ui.button(name))
//                                     .clicked()
//                                 {
//                                     application.memory_map.center_at(airport.position);
//                                     application.selected_airport = Some(airport.clone());
//                                     let query = format!(
//                                         "SELECT * FROM estadoVuelos WHERE destiny = '{}' AND date = '{}';",
//                                         airport.name, application.airport_date
//                                     );
//                                     if let Ok(mut stream) = TcpStream::connect("127.0.0.1:9000") {
//                                         let encrypted_query = encrypt_message(query.as_str());

//                                         if let Err(e) = stream.write_all(&encrypted_query) {
//                                             eprintln!("Error sending query: {}", e);
//                                         }
//                                         if let Err(e) = stream.flush() {
//                                             eprintln!("Error flushing stream: {}", e);
//                                         }
//                                     }
//                                 }
//                             });
//                         });
//                     }
//                 });
//             });
//     }
//     if let Some(selected_airport) = &application.selected_airport.clone() {
//         list_planes_of_airport(ui, &selected_airport.planes, application);
//     }
// }

fn list_airports_destiny(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
    if !airports.is_empty() {
        egui::Window::new("Lista de aeropuertos destino")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::RIGHT_CENTER, [-10., 10.])
            .show(ui.ctx(), |ui| {
                show_airports_destiny_list(ui, airports, application);
            });
    }
    if let Some(selected_airport) = &application.selected_airport.clone() {
        list_planes_of_airport(ui, &selected_airport.planes, application);
    }
}

fn show_airports_destiny_list(ui: &mut Ui, airports: &[Airport], application: &mut Aplication) {
    egui::ScrollArea::vertical().show(ui, |ui| {
        for airport in airports {
            let name = format!("{}: {}", airport.icon, airport.name);

            ui.push_id(airport.name.clone(), |ui| {
                ui.scope(|ui| {
                    ui.style_mut().visuals.widgets.inactive.weak_bg_fill = Color32::TRANSPARENT;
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
}

fn ask_posistion_plane() -> io::Result<JoinHandle<()>> {
    Ok(thread::spawn(move || {
        if let Err(e) = start_flight_queries() {
            eprintln!("Error starting flight queries: {}", e);
        }
        loop {
            thread::sleep(Duration::from_secs(1));
        }
    }))
}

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

// fn start_listening_client(state: Arc<Mutex<State>>) -> io::Result<JoinHandle<()>> {
//     let listener = TcpListener::bind("127.0.0.1:9020")?;
//     println!("UI Server listening on port 9020");
//     let pool = ThreadPool::new(5);

//     Ok(thread::spawn(move || {
//         if let Ok(stream) = listener.accept() {
//             let (mut stream, addr) = stream;
//             println!("Client connection accepted from: {}", addr);
//             let state = Arc::clone(&state);
//             let mut buffer = [0u8; 1024];

//             loop {
//                 match stream.read(&mut buffer) {
//                     Ok(0) => {
//                         println!("Client disconnected");
//                         break;
//                     }
//                     Ok(n) => {
//                         let encrypted_data = &buffer[..n];
//                         let decrypted_message = decrypt_message(encrypted_data);
//                         println!("LLEGO EL MENSAJE {}", decrypted_message);
//                         if !decrypted_message.is_empty() {
//                             let records = split_merged_records(&decrypted_message);

//                             for record in records {
//                                 let parts: Vec<&str> = record.split(',').collect();
//                                 if parts.len() >= 2 {
//                                     let parts_owned: Vec<String> =
//                                         parts.iter().map(|&s| s.trim().to_string()).collect();
//                                     let state = Arc::clone(&state);

//                                     pool.execute(move || {
//                                         let parts_ref: Vec<&str> =
//                                             parts_owned.iter().map(|s| s.as_str()).collect();
//                                         parse_response_and_add_plane(parts_ref, &state);
//                                     });
//                                 }
//                             }
//                         }
//                     }
//                     Err(e) => {
//                         eprintln!("Error reading from client: {}", e);
//                         if e.kind() == io::ErrorKind::WouldBlock {
//                             continue;
//                         }
//                         break;
//                     }
//                 }
//             }
//         }
//     }))
// }

fn start_listening_client(state: Arc<Mutex<State>>) -> io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind("127.0.0.1:9020")?;
    println!("UI Server listening on port 9020");
    let pool = ThreadPool::new(5);

    Ok(thread::spawn(move || {
        if let Ok((stream, addr)) = listener.accept() {
            println!("Client connection accepted from: {}", addr);
            let state = Arc::clone(&state);
            handle_client_connection(stream, state, pool);
        }
    }))
}

fn handle_client_connection(mut stream: TcpStream, state: Arc<Mutex<State>>, pool: ThreadPool) {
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

    // Recolectar todas las líneas primero
    let lines: Vec<String> = reader.lines().map_while(Result::ok).collect();

    // Procesar queries en paralelo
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

        update_state(self);

        egui::CentralPanel::default()
            .frame(frame)
            .show(context, |ui| {
                let state_guard = self.state.lock().expect("Failed to lock state").clone();

                show_map(ui, self, &state_guard);
                show_utility_windows(ui, self);
                show_list(ui, self, &state_guard);

                egui::Context::request_repaint(context)
            });
    }
}

fn update_state(aplication: &mut Aplication) {
    if let Ok(new_state) = aplication.receive_state.try_recv() {
        if let Ok(mut state) = aplication.state.lock() {
            *state = new_state;
        }
    }
}

fn show_map(ui: &mut Ui, aplication: &mut Aplication, state_guard: &State) {
    let initial_position: walkers::Position = icons::obelisco();

    let map: &mut (dyn TilesManager + Send) =
        match aplication.options_map.get_mut(&aplication.chosen_style_map) {
            Some(map) => map.as_mut(),
            None => {
                eprintln!(
                    "Failed to get map for style {:?}",
                    aplication.chosen_style_map
                );
                return;
            }
        };

    let showing_map: Map<'_, '_, '_> =
        Map::new(Some(map), &mut aplication.memory_map, initial_position);

    let final_map: Map<'_, '_, '_> = showing_map
        .with_plugin(plugins::show_planes(&state_guard.planes))
        .with_plugin(plugins::show_airports(&state_guard.airports))
        .with_plugin(plugins::show_airports_destiny(
            &state_guard.airports_destiny,
        ))
        .with_plugin(&mut aplication.clicks);

    // Draw the map widget.
    ui.add(final_map);
}

fn show_utility_windows(ui: &mut Ui, aplication: &mut Aplication) {
    use buttons::*;
    zoom(ui, &mut aplication.memory_map);
    go_to_initial_position(ui, &mut aplication.memory_map);
    aplication.clicks.show_position(ui);
}

fn show_list(ui: &mut Ui, aplication: &mut Aplication, state_guard: &State) {
    list(ui, aplication);

    // Usar los métodos del state mientras tenemos el lock
    match aplication.list {
        List::Airports => list_airports(ui, &state_guard.airports(), aplication),
        List::AirportsDestiny => {
            list_airports_destiny(ui, &state_guard.airports_destiny(), aplication)
        }
        List::Planes => list_planes_of_airport(ui, &state_guard.planes(), aplication),
    }
}
