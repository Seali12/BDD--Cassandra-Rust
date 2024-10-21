mod icons;
mod provide_carto;
mod buttons;
mod plugins;
mod airport;
mod plane;

use std::collections::HashMap;

use provide_carto::CartoMap;
use egui::Context;
use walkers::{HttpOptions, Map, MapMemory, Tiles, TilesManager};

use crate::{plugins::ClickWatcher, plugins::SombreadoCircular};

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
}

impl Aplication {
    pub fn new(context: Context) -> Self {
        egui_extras::install_image_loaders(&context);

        Self {
            options_map: map_style(context.to_owned()),
            chosen_style_map: Provider::CartoMaps,
            memory_map: MapMemory::default(),
            clicks: Default::default(),
        }
    }
}

impl eframe::App for Aplication {
    fn update(&mut self, context: &egui::Context, _frame: &mut eframe::Frame) {
        let frame: egui::Frame = egui::Frame {
            fill: context.style().visuals.panel_fill,
            ..Default::default()
        };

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

                let plane = plane::Plane::new(-58.3816, -34.6062);
                let vector_planes = vec![plane];

                let airport = airport::Airport::new(-58.3820, -34.6065);
                let vector_airports = vec![airport];

                let final_map = showing_map
                    .with_plugin(plugins::show_planes(vector_planes))
                    .with_plugin(plugins::show_airports(vector_airports))
                    .with_plugin(SombreadoCircular {})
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
            });
    }
}
