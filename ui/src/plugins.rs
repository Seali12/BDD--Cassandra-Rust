use egui::{Color32, Painter, Response};
use walkers::{
    extras::{Place, Places},
    Plugin, Position, Projector,
};

use crate::{icons, airport::Airport, plane::Plane};

pub fn show_planes(planes: &[Plane]) -> impl Plugin {
    let mut places = Vec::new();

    for plane in planes.iter(){
        places.push(Place {
            position: plane.position,
            label: plane.name.clone(),
            symbol: plane.icon.chars().next().unwrap(),
            style: plane.style.clone(),
        });
    }

    Places::new(places)
}

pub fn show_airports(airports: &[Airport]) -> impl Plugin {
    let mut places = Vec::new();

    for airport in airports.iter(){
        places.push(Place {
            position: airport.position,
            label: airport.name.clone(),
            symbol: airport.icon,
            style: airport.style.clone(),
        });
    }

    Places::new(places)

}

/// Sample map plugin which draws custom stuff on the map.
pub struct SombreadoCircular {}

impl Plugin for SombreadoCircular {
    fn run(&mut self, response: &Response, painter: Painter, projector: &Projector) {
        // Position of the point we want to put our shapes.
        let position = icons::plane();

        // Project it into the position on the screen.
        let position = projector.project(position).to_pos2();

        let radius = 50.;

        let hovered = response
            .hover_pos()
            .map(|hover_pos| hover_pos.distance(position) < radius)
            .unwrap_or(false);

        painter.circle_filled(
            position,
            radius,
            Color32::BLACK.gamma_multiply(if hovered { 0.5 } else { 0.2 }),
        );
    }
}

#[derive(Default, Clone)]
pub struct ClickWatcher {
    pub clicked_at: Option<Position>,
}

impl ClickWatcher { // Donde hiciste click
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
            painter.circle_filled(projector.project(position).to_pos2(), 5.0, Color32::BLUE);
        }
    }
}
