use egui::{Align2, RichText, Ui, Window};
use walkers::MapMemory;

#[derive(Default)]
pub struct NewFlight {
    pub flight_number: String,
    pub status: String,
    pub origin: String,
    pub destiny: String,
    pub date: String,
}

pub fn zoom(ui: &Ui, map_memory: &mut MapMemory) {
    Window::new("Map")
        .collapsible(false)
        .resizable(false)
        .title_bar(false)
        .anchor(Align2::LEFT_BOTTOM, [10., -10.])
        .show(ui.ctx(), |ui| {
            ui.horizontal(|ui| {
                if ui
                    .add_sized([40., 40.], egui::Button::new(RichText::new("➕").heading()))
                    .clicked()
                {
                    let _ = map_memory.zoom_in();
                }

                if ui
                    .add_sized([40., 40.], egui::Button::new(RichText::new("➖").heading()))
                    .clicked()
                {
                    let _ = map_memory.zoom_out();
                }
            });
        });
}

pub fn insert_flight_dialog(
    ui: &Ui,
    show_dialog: &mut bool,
    new_flight: &mut NewFlight,
) -> Option<NewFlight> {
    let mut submitted = None;

    if *show_dialog {
        Window::new("New Flight")
            .collapsible(false)
            .resizable(false)
            .anchor(Align2::CENTER_CENTER, [0.0, 0.0])
            .show(ui.ctx(), |ui| {
                ui.vertical(|ui| {
                    ui.horizontal(|ui| {
                        ui.label("Fligth number:");
                        ui.text_edit_singleline(&mut new_flight.flight_number);
                    });

                    ui.horizontal(|ui| {
                        ui.label("Status:");
                        ui.text_edit_singleline(&mut new_flight.status);
                    });

                    ui.horizontal(|ui| {
                        ui.label("Origin:");
                        ui.text_edit_singleline(&mut new_flight.origin);
                    });

                    ui.horizontal(|ui| {
                        ui.label("Destiny:");
                        ui.text_edit_singleline(&mut new_flight.destiny);
                    });

                    ui.horizontal(|ui| {
                        ui.label("Date (YYYY-MM-DD):");
                        ui.text_edit_singleline(&mut new_flight.date);
                    });

                    ui.horizontal(|ui| {
                        if ui.button("Save").clicked() {
                            submitted = Some(NewFlight {
                                flight_number: new_flight.flight_number.clone(),
                                status: new_flight.status.clone(),
                                origin: new_flight.origin.clone(),
                                destiny: new_flight.destiny.clone(),
                                date: new_flight.date.clone(),
                            });
                            *show_dialog = false;
                        }
                        if ui.button("Cancel").clicked() {
                            *show_dialog = false;
                        }
                    });
                });
            });
    }

    submitted
}

pub fn go_to_initial_position(ui: &Ui, map_memory: &mut MapMemory) {
    if let Some(position) = map_memory.detached() {
        Window::new("Center")
            .collapsible(false)
            .resizable(false)
            .title_bar(false)
            .anchor(Align2::RIGHT_BOTTOM, [-10., -10.])
            .show(ui.ctx(), |ui| {
                ui.label("Centro del mapa: ");
                ui.label(format!("{:.04} {:.04}", position.lon(), position.lat()));

                if ui
                    .add_sized([40., 40.], egui::Button::new(RichText::new("📍").heading()))
                    .clicked()
                {
                    map_memory.follow_my_position();
                }
            });
    }
}
