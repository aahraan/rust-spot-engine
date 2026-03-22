use crate::models::{Order, EngineEvent};
use crate::orderbook::OrderBook;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;

pub struct WriteAheadLog {
    file: BufWriter<File>,
}

impl WriteAheadLog {
    pub fn new<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        
        Ok(WriteAheadLog {
            file: BufWriter::new(file),
        })
    }

    pub fn new_truncated<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        
        Ok(WriteAheadLog {
            file: BufWriter::new(file),
        })
    }

    pub fn append_event(&mut self, event: &EngineEvent) -> io::Result<()> {
        let encoded: Vec<u8> = bincode::serialize(event)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        
        let length = encoded.len() as u32;
        self.file.write_all(&length.to_le_bytes())?;
        self.file.write_all(&encoded)?;
        self.file.flush()?;
        
        // Ensure data is synced to physical disk
        self.file.get_ref().sync_data()?;
        
        Ok(())
    }
}

pub fn save_snapshot<P: AsRef<Path>>(path: P, book: &OrderBook) -> io::Result<()> {
    // Write to a temporary file first
    let tmp_path = format!("{}.tmp", path.as_ref().display());
    let file = File::create(&tmp_path)?;
    let mut writer = BufWriter::new(file);

    let encoded: Vec<u8> = bincode::serialize(book)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    
    writer.write_all(&encoded)?;
    writer.flush()?;
    writer.get_ref().sync_data()?;

    // Atomic rename to replace the old snapshot
    std::fs::rename(tmp_path, path)?;

    Ok(())
}

pub fn recover_all_markets() -> io::Result<std::collections::HashMap<String, OrderBook>> {
    let mut books = std::collections::HashMap::new();

    let entries = match std::fs::read_dir(".") {
        Ok(e) => e,
        Err(_) => return Ok(books),
    };

    for entry in entries {
        if let Ok(entry) = entry {
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("wal") {
                if let Some(symbol) = path.file_stem().and_then(|s| s.to_str()) {
                    let mut book = OrderBook::new();
                    
                    if let Ok(file) = File::open(&path) {
                        let mut reader = BufReader::new(file);
                        loop {
                            let mut len_bytes = [0u8; 4];
                            if reader.read_exact(&mut len_bytes).is_err() {
                                break;
                            }
                            let len = u32::from_le_bytes(len_bytes) as usize;
                            let mut data = vec![0u8; len];
                            if reader.read_exact(&mut data).is_err() {
                                break;
                            }
                            
                            if let Ok(event) = bincode::deserialize::<EngineEvent>(&data) {
                                match event {
                                    EngineEvent::Place(order) => { book.process_order(order); },
                                    EngineEvent::Cancel(_, id) => { let _ = book.cancel_order(id); },
                                }
                            }
                        }
                    }
                    books.insert(symbol.to_string(), book);
                }
            }
        }
    }
    
    Ok(books)
}
