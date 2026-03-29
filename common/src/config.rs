use std::env;

pub struct Config {
    pub database_url: String,
    pub listen_addr: String,
    pub storage_dir: String,
}

impl Config {
    pub fn from_env() -> Self {
        let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
        let listen_addr = env::var("LISTEN_ADDR").expect("LISTEN_ADDR must be set");
        let storage_dir = env::var("STORAGE_DIR").expect("STORAGE_DIR must be set");

        Config {
            database_url,
            listen_addr,
            storage_dir,
        }
    }
}