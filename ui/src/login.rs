//! Login screen module
use egui::{CentralPanel, Context, Window};
use std::fs::File;
use std::io::{BufRead, BufReader};

/// Struct that represents the login screen
pub struct LoginScreen {
    username: String,
    password: String,
    error_message: String,
    authenticated: bool,
    permission: String, 
}

impl LoginScreen {
    /// Creates a new instance of the login screen
    pub fn new() -> Self {
        Self {
            username: String::new(),
            password: String::new(),
            error_message: String::new(),
            authenticated: false,
            permission: String::new(), 
        }
    }

    // Add getter for permission
    pub fn get_permission(&self) -> String {
        self.permission.clone()
    }

    fn validate_credentials(&mut self) -> bool {
        if let Ok(file) =
            File::open("D:/Tp2deymo/Finalizacion-UI/24C2-Mani-Manito/node/accounts.txt")
        {
            let reader = BufReader::new(file);

            // Iterate through each line in the file
            for line in reader.lines().map_while(Result::ok) {
                let creds: Vec<&str> = line.split(',').collect();
                if creds.len() == 3 {
                    let stored_username = creds[0].to_string();
                    let stored_password = creds[1].to_string();
                    let stored_permission = creds[2].to_string();

                    // Check if credentials match
                    if self.username == stored_username && self.password == stored_password {
                        self.authenticated = true;
                        self.permission = stored_permission;
                        return true;
                    }
                }
            }
        }

        self.error_message = "Invalid username or password".to_string();
        false
    }
    /// Show the ui of the login screen
    /// ask for user and password and validate them
    pub fn show(&mut self, ctx: &Context) -> bool {
        CentralPanel::default().show(ctx, |_ui| {
            Window::new("Login")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.vertical_centered(|ui| {
                        ui.heading("Flight Tracking System");
                        ui.add_space(20.0);

                        ui.horizontal(|ui| {
                            ui.label("Username: ");
                            ui.text_edit_singleline(&mut self.username);
                        });

                        ui.horizontal(|ui| {
                            ui.label("Password: ");
                            ui.add(egui::TextEdit::singleline(&mut self.password).password(true));
                        });

                        if !self.error_message.is_empty() {
                            ui.colored_label(egui::Color32::RED, &self.error_message);
                        }

                        ui.add_space(10.0);

                        if ui.button("Login").clicked() {
                            self.validate_credentials();
                        }
                    });
                });
        });

        self.authenticated
    }
}
