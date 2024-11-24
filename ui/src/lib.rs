mod airport;
mod buttons;
mod icons;
pub mod logic;
mod plane;
mod plugins;
mod provide_carto;

use std::{collections::HashMap, net::TcpStream, sync::mpsc::{Receiver, Sender}};

use crate::plugins::ClickWatcher;
use airport::Airport;
use buttons::NewFlight;
use egui::{Color32, Context, Ui};
use lib::configuration::Configuration;
use logic::{state::State, command::Command};
use plane::Plane;
use provide_carto::CartoMap;
use std::io::Write;
use walkers::{HttpOptions, Map, MapMemory, Tiles, TilesManager};

pub enum List {
    Airports,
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
    state: State,
    receive_state: Receiver<State>,
    send_command: Sender<Command>,
    list: List,
    selected_airport: Option<Airport>,
    configuration: Configuration,
}

impl Aplication {
    pub fn new(receive_state: Receiver<State>, send_command: Sender<Command>, context: Context) -> Self {
        egui_extras::install_image_loaders(&context);

        Self {
            options_map: map_style(context.to_owned()),
            chosen_style_map: Provider::CartoMaps,
            memory_map: MapMemory::default(),
            clicks: Default::default(),
            state: State::new(),
            receive_state,
            send_command,
            list: List::Airports,
            selected_airport: None,
            configuration: Configuration::from_argv().unwrap_or_default(),
        }
    }

    fn show_authentication(&mut self, ui: &mut egui::Ui) {
        egui::Window::new("Sign in")
            .collapsible(false)
            .movable(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0., 0.])
            .show(ui.ctx(), |ui| {
                let mut user = self
                    .configuration
                    .get::<String>("user")
                    .unwrap_or("".to_string());
                let mut password = self
                    .configuration
                    .get::<String>("password")
                    .unwrap_or("".to_string());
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

                ui.label("Port");
                ui.add_sized([350., 20.], |ui: &mut Ui| {
                    ui.text_edit_singleline(&mut port)
                });

                self.configuration.set("user", user);
                self.configuration.set("password", password);
                self.configuration.set("port", port);

                if let Some(error) = self.state.error_message.as_ref() {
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
            });
    }

    fn show_application(&mut self, ui: &mut Ui) {
        // coordenadas iniciales
        let initial_position: walkers::Position = icons::obelisco();

        let map: &mut (dyn TilesManager + Send) = self
            .options_map
            .get_mut(&self.chosen_style_map)
            .unwrap()
            .as_mut();

        let showing_map: Map<'_, '_, '_> =
            Map::new(Some(map), &mut self.memory_map, initial_position);

        let final_map: Map<'_, '_, '_> = showing_map
            .with_plugin(plugins::show_planes(&self.state.planes))
            .with_plugin(plugins::show_airports(&self.state.airports))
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

        match self.list {
            List::Airports => list_airports(ui, &self.state.airports(), self),
            List::Planes => list_planes_of_airport(ui, &self.state.planes(), self),
        }
    }
}

fn list(ui: &mut Ui, aplication: &mut Aplication) {
    use std::cell::RefCell;
    thread_local! {
        static SHOW_INSERT_DIALOG: RefCell<bool> = const { RefCell::new(false) };
        static NEW_FLIGHT: RefCell<Option<NewFlight>> = const { RefCell::new(None) };
    }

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
        .anchor(egui::Align2::RIGHT_BOTTOM, [-10., -10.])
        .show(ui.ctx(), |ui| {
            egui::ScrollArea::horizontal().show(ui, |ui| {
                ui.horizontal(|ui| {
                    if ui.button("Airports").clicked() {
                        aplication.list = List::Airports;
                    }
                    if ui.button("New").clicked() {
                        SHOW_INSERT_DIALOG.with(|show| {
                            *show.borrow_mut() = true;
                        });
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
                            if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:8999")) {
                                if let Err(e) = writeln!(stream, "{}", query) {
                                    eprintln!("Error sending query: {}", e);
                                }
                            }
                            // reseteamos el formulario
                            *new_flight = NewFlight::default();
                        }
                    });
                }
            });
        });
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
                        let name = format!("{}: {}", plane.icon, plane.name);

                        ui.scope(|ui| {
                            ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
                                Color32::TRANSPARENT;
                            if ui
                                .add_sized([350., 40.], |ui: &mut Ui| ui.button(name))
                                .clicked()
                            {
                                //Si clickeas el aeropuerto te lleva a esa posición.
                                aplication.memory_map.center_at(plane.position);
                            }
                        });
                    }
                });
            });
    }
}
fn list_airports(ui: &mut Ui, airports: &[Airport], aplication: &mut Aplication) {
    if !airports.is_empty() {
        egui::Window::new("Lista de aeropuertos")
            .collapsible(false)
            .movable(true)
            .resizable(true)
            .collapsible(true)
            .anchor(egui::Align2::RIGHT_TOP, [-10., 10.])
            .show(ui.ctx(), |ui| {
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for airport in airports {
                        let name = format!("{}: {}", airport.icon, airport.name);

                        // Usamos `ui.push_id` para evitar conflictos de ID.
                        ui.push_id(airport.name.clone(), |ui| {
                            ui.scope(|ui| {
                                ui.style_mut().visuals.widgets.inactive.weak_bg_fill =
                                    Color32::TRANSPARENT;
                                if ui
                                    .add_sized([350., 40.], |ui: &mut Ui| ui.button(name))
                                    .clicked()
                                {
                                    // Actualizamos la posición y seleccionamos el aeropuerto
                                    aplication.memory_map.center_at(airport.position);
                                    aplication.selected_airport = Some(airport.clone());
                                    let query = format!(
                                        "SELECT * FROM estadoVuelos WHERE origin = '{}' AND date = '2024-10-28';",
                                        airport.name
                                    );
                                    if let Ok(mut stream) = TcpStream::connect("127.0.0.1:8999") {
                                        if let Err(e) = writeln!(stream, "{}", query) {
                                            eprintln!("Error sending query: {}", e);
                                        }
                                    }
                                }
                            });
                        });
                    }
                });
            });
    }

    if let Some(selected_airport) = aplication.selected_airport.clone() {
        list_planes_of_airport(ui, &selected_airport.planes, aplication);
    }
}

impl eframe::App for Aplication {
    fn update(&mut self, context: &egui::Context, _frame: &mut eframe::Frame) {
        let frame: egui::Frame = egui::Frame {
            fill: context.style().visuals.panel_fill,
            ..Default::default()
        };

        if let Ok(state) = self.receive_state.try_recv() {
            self.state = state;
        }

        egui::CentralPanel::default()
            .frame(frame)
            .show(context, |ui| {
                if !self.state.connected {
                    self.show_authentication(ui);
                } else {
                    self.show_application(ui);
                }

                egui::Context::request_repaint(context)
            });
    }
}
