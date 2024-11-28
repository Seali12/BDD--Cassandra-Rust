use std::sync::mpsc::channel;

use ui::Aplication;

use eframe::{App, CreationContext};

use egui::ViewportBuilder;

use login::LoginScreen;

mod login;

/// Wrapper for the app
struct AppWrapper {
    login: LoginScreen,
    app: Option<Aplication>,
}

impl AppWrapper {
    fn new(_cc: &CreationContext) -> Self {
        Self {
            login: LoginScreen::new(),
            app: None,
        }
    }
}

impl App for AppWrapper {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        if self.app.is_none() {
            if self.login.show(ctx) {
                let (_send_state, receive_state) = channel();

                let permission: String = self.login.get_permission(); // Get permission
                
                self.app = Some(Aplication::new(receive_state, ctx.clone(), permission));
            }
        } else if let Some(app) = self.app.as_mut() {
            app.update(ctx, frame);
        }
    }
}

fn main() -> Result<(), eframe::Error> {
    let options: eframe::NativeOptions = eframe::NativeOptions {
        viewport: ViewportBuilder::default().with_inner_size([300.0, 200.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Flight Tracking System",
        options,
        Box::new(|cc| Box::new(AppWrapper::new(cc))),
    )
}
