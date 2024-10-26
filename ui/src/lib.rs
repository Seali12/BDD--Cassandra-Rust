mod icons;
mod provide_carto;
mod buttons;
mod plugins;
mod airport;
mod plane;
pub mod logic;

use std::{collections::HashMap, sync::mpsc::{Receiver, Sender}};

use logic::{state::State, command::Command};
use provide_carto::CartoMap;
use egui::{Context, Ui};
use walkers::{HttpOptions, Map, MapMemory, Tiles, TilesManager};

use crate::plugins::ClickWatcher;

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
}

impl Aplication {
    pub fn new(send_command: Sender<Command>, receive_state: Receiver<State>, context: Context) -> Self {
        egui_extras::install_image_loaders(&context);
        


        Self {
            options_map: map_style(context.to_owned()),
            chosen_style_map: Provider::CartoMaps,
            memory_map: MapMemory::default(),
            clicks: Default::default(), 
            state: State::new(),
            receive_state,
            send_command,
        }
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
                // coordenadas iniciales
                let initial_position: walkers::Position = icons::obelisco();

                let map: &mut (dyn TilesManager + Send) = self
                    .options_map
                    .get_mut(&self.chosen_style_map)
                    .unwrap()
                    .as_mut();

                let showing_map: Map<'_, '_, '_> = Map::new(Some(map), &mut self.memory_map, initial_position);

                let final_map: Map<'_, '_, '_> = showing_map
                    //.with_plugin(plugins::show_planes(&self.planes))
                    //.with_plugin(plugins::show_airports(&self.airports))
                    .with_plugin(&mut self.clicks);

                // Draw the map widget.
                ui.add(final_map);

                // Draw utility windows.
                {
                    use buttons::*;

                    zoom(ui, &mut self.memory_map);
                    self.clicks.show_position(ui);
                }

                /*
                if !self.state.airports.is_empty() {
                    egui::Window::new("Lista de aeropuertos")
                        .collapsible(false)
                        .movable(true)
                        .resizable(true)
                        .collapsible(true)
                        .anchor(egui::Align2::RIGHT_TOP, [-10., 10.])
                        .show(ui.ctx(), |ui| {
                            egui::ScrollArea::vertical().show(ui, |ui| {
                                for airport in &self.state.airports() {
                                    let name = format!("{}: {}", airport.icon, airport.name);
                                    ui.add_sized([350., 40.], |ui: &mut Ui| {
                                        ui.label(name)
                                    });
                                }
                            });
                        });
                }
                */

                /*
                if !self.planes.is_empty() {
                    egui::Window::new("Lista de aviones")
                        .collapsible(false)
                        .movable(true)
                        .resizable(true)
                        .collapsible(true)
                        .anchor(egui::Align2::RIGHT_TOP, [-10., 10.])
                        .show(ui.ctx(), |ui| {
                            egui::ScrollArea::vertical().show(ui, |ui| {
                                for plane in &self.state.planes() {
                                    let name = format!("{}: {}", plane.icon, plane.name);
                                    ui.add_sized([350., 40.], |ui: &mut Ui| {
                                        ui.label(name)
                                    });
                                }
                            });
                        });
                }
                */

                egui::Context::request_repaint(context)
            });
    }
}
