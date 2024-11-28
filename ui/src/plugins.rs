/// Module for the icons of the planes and airports
use egui::{Color32, Painter, Response};

use walkers::{
    extras::{Place, Places, Style},
    Plugin, Position, Projector,
};

use crate::{airport::Airport, plane::Plane};

/// Show the planes in the map
pub fn show_planes(planes: &[Plane]) -> impl Plugin {
    let mut places: Vec<Place> = Vec::new();

    for plane in planes.iter() {
        places.push(Place {
            position: plane.position,
            // label: format!("Flight number: {}, state: {}", plane.name, plane.return_last_status()),
            label: format!("Flight number: {}", plane.name),
            symbol: "✈️".chars().next().unwrap_or('▶'),
            style: Style::default(),
        });
    }

    Places::new(places)
}
/// Show the airports in the map
pub fn show_airports(airports: &[Airport]) -> impl Plugin {
    let mut places: Vec<Place> = Vec::new();

    for airport in airports.iter() {
        places.push(Place {
            position: airport.position,
            label: airport.name.clone(),
            symbol: '🏢',
            style: Style::default(),
        });
    }

    Places::new(places)
}
/// Show the airports in the map
pub fn show_airports_destiny(airports: &[Airport]) -> impl Plugin {
    let mut places: Vec<Place> = Vec::new();

    for airport in airports.iter() {
        places.push(Place {
            position: airport.position,
            label: airport.name.clone(),
            symbol: '🏢',
            style: Style::default(),
        });
    }

    Places::new(places)
}

/// Struct to watch the click in the map
#[derive(Default, Clone)]
pub struct ClickWatcher {
    pub clicked_at: Option<Position>,
}

impl ClickWatcher {
    /// show where did you click
    pub fn show_position(&mut self, ui: &egui::Ui) {
        if let Some(clicked_at) = self.clicked_at {
            egui::Window::new("Clicked Position")
                .collapsible(false)
                .resizable(false)
                .title_bar(false)
                .anchor(egui::Align2::CENTER_BOTTOM, [0., -10.])
                .show(ui.ctx(), |ui| {
                    ui.label(format!("{:.04} {:.04}", clicked_at.lon(), clicked_at.lat()))
                        .on_hover_text("last clicked position");

                    if ui.button("Cerrar").clicked() {
                        self.clear()
                    }
                });
        }
    }

    pub fn clear(&mut self) {
        self.clicked_at = None;
    }
}

impl Plugin for &mut ClickWatcher {
    fn run(&mut self, response: &Response, painter: Painter, projector: &Projector) {
        if !response.changed() && response.clicked_by(egui::PointerButton::Primary) {
            self.clicked_at = response
                .interact_pointer_pos()
                .map(|p| projector.unproject(p - response.rect.center()));
        }

        if let Some(position) = self.clicked_at {
            painter.circle_filled(projector.project(position).to_pos2(), 5.0, Color32::RED);
        }
    }
}
