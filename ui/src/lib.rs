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
    flight_selecter::start_flight_selects,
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
use std::cell::RefCell;
use std::io::Write;
use walkers::{HttpOptions, Map, MapMemory, Tiles, TilesManager};

thread_local! {
    static SHOW_INSERT_DIALOG: RefCell<bool> = const { RefCell::new(false) };
    static NEW_FLIGHT: RefCell<Option<NewFlight>> = const { RefCell::new(None) };
    static NEW_FLIGHT_TRACKED: RefCell<Option<NewFlightTracked>> = const { RefCell::new(None) };
    static SHOW_INSERT_DIALOG_TRACKED: RefCell<bool> = const { RefCell::new(false) };
}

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
    popup_up: bool,
    show_plane_info: Option<String>,
    air_date: String,
    p_name: String,
    new_st: String,
    n_air: String,
    permission: String,
    port_client: String,
}
impl Aplication {
    /// Create a new Aplication, load the the image ui, listen to the client
    /// ask for the plane for each ariport and start the thread to ask for the position of the plane
    pub fn new(receive_state: Receiver<State>, context: Context, permission: String) -> Self {
        egui_extras::install_image_loaders(&context);
        let state = Arc::new(Mutex::new(State::new_airports_origin()));

        let port = match read_first_line_from_file("../client/puertos.txt") {
            Ok(port) => {
                println!("Segundo puerto leído: {}", port);
                port
            }
            Err(e) => {
                eprintln!("Error leyendo el segundo puerto: {}", e);
                "default_port".to_string()
            }
        };
        let port_client = format!("127.0.0.1:{}", port);

        let state_clone = Arc::clone(&state);
        if let Err(e) = start_listening_client(state_clone) {
            eprintln!("Error starting server: {}", e);
        }

        // Usar port_client.lock() para obtener el valor actual
        if let Err(e) = read_airports_ask_for_planes("2024-10-28".to_string(), port_client.clone())
        {
            eprintln!("Error loading initial planes: {}", e);
        }

        thread::sleep(Duration::from_secs(1));
        if let Err(e) = ask_posistion_plane(port_client.clone()) {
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
            popup_up: false,
            air_date: "2024-10-28".to_string(),
            show_plane_info: None,
            p_name: "".to_string(),
            new_st: "".to_string(),
            n_air: "".to_string(),
            permission,
            port_client,
        }
    }
}

fn read_first_line_from_file(file_path: &str) -> io::Result<String> {
    let file = File::open(file_path)?;
    let reader = io::BufReader::new(file);
    let mut lines = reader.lines();
    if let Some(Ok(first_line)) = lines.next() {
        Ok(first_line)
    } else {
        Err(io::Error::new(io::ErrorKind::Other, "First line not found"))
    }
}

fn ask_posistion_plane(port_client: String) -> io::Result<JoinHandle<()>> {
    Ok(thread::spawn(move || {
        if let Err(e) = start_flight_selects(port_client) {
            eprintln!("Error starting flight queries: {}", e);
        }
        loop {
            thread::sleep(Duration::from_secs(1));
        }
    }))
}

fn list(ui: &mut Ui, app: &mut Aplication) {
    initialize_flight_states();

    egui::Window::new("📝")
        .collapsible(false)
        .movable(true)
        .resizable(true)
        .collapsible(true)
        .anchor(egui::Align2::CENTER_BOTTOM, [-10., -10.])
        .show(ui.ctx(), |ui| {
            render_buttons(ui, app);
            handle_new_flight(ui, app);
            handle_new_flight_tracked(ui, app);
            handle_popup_status(ui, app);
            buttons::insert_date(ui, &mut app.open_popup_date, &mut app.air_date);
        });
}

fn initialize_flight_states() {
    NEW_FLIGHT_TRACKED.with(|f: &RefCell<Option<NewFlightTracked>>| {
        if f.borrow().is_none() {
            *f.borrow_mut() = Some(NewFlightTracked::default())
        }
    });
    NEW_FLIGHT.with(|f| {
        if f.borrow().is_none() {
            *f.borrow_mut() = Some(NewFlight::default())
        }
    });
}

fn render_buttons(ui: &mut Ui, app: &mut Aplication) {
    egui::ScrollArea::horizontal().show(ui, |ui| {
        ui.horizontal(|ui| {
            if app.permission == "write" {
                render_write_buttons(ui, app);
            } else if app.permission == "read" {
                render_read_buttons(ui, app);
            }
        });
    });
}

fn render_write_buttons(ui: &mut Ui, app: &mut Aplication) {
    if ui.button("Airports_Origin").clicked() {
        app.list = List::Airports;
    }
    if ui.button("Airports_Destiny").clicked() {
        app.list = List::AirportsDestiny;
    }
    if ui.button("New Plane").clicked() {
        SHOW_INSERT_DIALOG.with(|show| *show.borrow_mut() = true);
    }
    if ui.button("New Plane Tracked").clicked() {
        SHOW_INSERT_DIALOG_TRACKED.with(|show| *show.borrow_mut() = true);
    }
    if ui.button("Select Date").clicked() {
        app.open_popup_date = true;
    }
    if ui.button("Change status").clicked() {
        app.popup_up = true;
    }
}

fn render_read_buttons(ui: &mut Ui, app: &mut Aplication) {
    if ui.button("Airports_Origin").clicked() {
        app.list = List::Airports;
    }
    if ui.button("Airports_Destiny").clicked() {
        app.list = List::AirportsDestiny;
    }
    if ui.button("Select Date").clicked() {
        app.open_popup_date = true;
    }
}

fn handle_new_flight(ui: &mut Ui, app: &mut Aplication) {
    NEW_FLIGHT.with(|flight| {
        let mut flight = flight.borrow_mut();
        if let Some(new_flight) = flight.as_mut() {
            SHOW_INSERT_DIALOG.with(|show| {
                let mut show = show.borrow_mut();
                if let Some(submitted_flight) =
                    buttons::insert_flight_dialog(ui, &mut show, new_flight)
                {
                    send_flight_query(submitted_flight, app.port_client.clone());
                    *new_flight = NewFlight::default();
                }
            });
        }
    });
}

fn send_flight_query(flight: NewFlight, port_client: String) {
    let query = format!(
        "INSERT INTO estadoVuelos (flight_number, status, origin, destiny, date) VALUES ('{}', '{}', '{}', '{}', '{}');",
        flight.flight_number, flight.status, flight.origin, flight.destiny, flight.date
    );
    if let Ok(mut stream) = TcpStream::connect(port_client) {
        let _ = stream
            .write_all(&encrypt_message(query.as_str()))
            .and_then(|_| stream.flush());
    }
}

fn handle_new_flight_tracked(ui: &mut Ui, app: &mut Aplication) {
    NEW_FLIGHT_TRACKED.with(|flight_tracked| {
        if let Some(new_flight_tracked) = flight_tracked.borrow_mut().as_mut() {
            SHOW_INSERT_DIALOG_TRACKED.with(|show| {
                if let Some(flight) =
                    buttons::insert_tracked_flight(ui, &mut show.borrow_mut(), new_flight_tracked)
                {
                    process_tracked_flight(flight, app);
                    *new_flight_tracked = NewFlightTracked::default();
                }
            });
        }
    });
}

fn process_tracked_flight(flight: NewFlightTracked, app: &mut Aplication) {
    let _ = app.state.lock().map(|mut state| {
        let _ = state.add_plane_to_airport(
            &flight.origin,
            &flight.dest,
            &flight.f_numb,
            "In Flight",
            &flight.date,
        );
        state.info_plane(vec![
            &flight.f_numb,
            &flight.fuel,
            &flight.speed,
            &flight.coord,
            &flight.origin,
            &flight.dest,
            &flight.date,
        ]);
    });
    send_tracked_flight_query(flight, app.port_client.clone());
}

fn handle_popup_status(ui: &mut Ui, app: &mut Aplication) {
    if app.popup_up {
        let result = buttons::change(
            ui,
            &mut app.popup_up,
            &mut app.p_name,
            &mut app.new_st,
            &mut app.n_air,
            &mut app.air_date,
        );
        if !result.is_empty() {
            let _ = app.state.lock().map(|mut state| {
                state.update_plane_status(app.p_name.as_str(), app.new_st.as_str());
            });
            update_status(result, app.port_client.clone());
            reset_popup_state(app);
        }
    }
}

fn reset_popup_state(app: &mut Aplication) {
    app.popup_up = false;
    app.p_name.clear();
    app.new_st.clear();
    app.air_date = "2024-10-28".to_string();
}

fn send_tracked_flight_query(flight: NewFlightTracked, port_client: String) {
    let query = format!(
        "INSERT INTO seguimientoVuelos (flight_number, fuel, speed, coordenates, origin, destiny, date) \
         VALUES ('{}', {}, {}, '{}', '{}', '{}','{}');",
        flight.f_numb, flight.fuel, flight.speed, flight.coord, flight.origin, flight.dest, flight.date
    );

    if let Ok(mut stream) = TcpStream::connect(port_client) {
        let _ = stream
            .write_all(&encrypt_message(query.as_str()))
            .and_then(|_| stream.flush());
    }
}

fn update_status(query: String, port_client: String) {
    if let Ok(mut stream) = TcpStream::connect(port_client) {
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
                show_planes_list(ui, planes, aplication);
            });
        show_plane_info(ui, aplication);
    }
}

fn show_planes_list(ui: &mut Ui, planes: &[Plane], aplication: &mut Aplication) {
    egui::ScrollArea::vertical().show(ui, |ui| {
        for plane in planes {
            if plane.get_date() == aplication.air_date {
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
                            airport.name, application.air_date
                        );
                        if let Ok(mut stream) = TcpStream::connect(application.port_client.clone())
                        {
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
                            airport.name, application.air_date
                        );
                        if let Ok(mut stream) = TcpStream::connect(application.port_client.clone())
                        {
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
    let listener = TcpListener::bind("0.0.0.0:9020")?;
    

    println!("UI Server listening on port 9020");
    let pool = ThreadPool::new(5);

    Ok(thread::spawn(move || {
        println!("ENTRO AL TRHEAD con listener {:?}", listener);
        if let Ok((stream, addr)) = listener.accept() {
            println!("Client connection accepted from: {}", addr);
            let state = Arc::clone(&state);
            handle_client_connection(stream, state, pool);
        }else {
            println!("NOSE CONECTO AL CLIENTE");
        }
    }))
}


fn handle_client_connection(mut stream: TcpStream, state: Arc<Mutex<State>>, pool: ThreadPool) {
    let mut buffer = [0u8; 1024];
    println!("STREAM HANDLE CONECTION {:?}",stream);
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => {
                println!("Client disconnected");
                break;
            }
            Ok(n) => {
                let encrypted_data = &buffer[..n];
                let decrypted_message = decrypt_message(encrypted_data);
                println!("Received message from UI: {}", decrypted_message);
                if !decrypted_message.is_empty() {
                    let records = split_merged_records(&decrypted_message);

                    for record in records {
                        let parts: Vec<&str> = record.split(',').collect();
                        if parts.len() >= 2 {
                            let parts_owned: Vec<String> =
                                parts.iter().map(|&s| s.trim().to_string()).collect();
                            let state = Arc::clone(&state);

                            let _ = pool.execute(move || {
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
                    "Avion {} agregado exitosamente al aeropuerto {} y en {}",
                    plane_name, airport_origin_name, airport_destiny_name
                ),
                Err(e) => eprintln!("Error al agregar el avión: {}", e),
            }
        }
    } else if let Ok(mut state) = state.lock() {
        state.info_plane(parts);
    }
}
fn read_airports_ask_for_planes(airport_date: String, port_client: String) -> io::Result<()> {
    let file = File::open("src/logic/airports_news/airportOrigin.txt")?;
    let reader = BufReader::new(file);
    let pool = ThreadPool::new(4);
    let lines: Vec<String> = reader.lines().map_while(Result::ok).collect();

    for line in lines {
        let date = airport_date.clone();
        let port_client_clone = port_client.clone();
        let _ = pool.execute(move || {
            let parts: Vec<&str> = line.split(',').collect();
            let query = format!(
                "SELECT * FROM estadoVuelos WHERE origin = '{}' AND date = '{}';",
                parts[0], date
            );

            if let Ok(mut stream) = TcpStream::connect(port_client_clone) {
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
        let state_clone = match self.state.lock() {
            Ok(state_guard) => state_guard.clone(),
            Err(err) => {
                eprintln!("Failed to lock state: {:?}", err);
                return;
            }
        };

        egui::CentralPanel::default()
            .frame(frame)
            .show(context, |ui| {
                show_map(ui, self, &state_clone);
                show_utility_windows(ui, self);
                show_list(ui, self, &state_clone);

                egui::Context::request_repaint(context);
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
