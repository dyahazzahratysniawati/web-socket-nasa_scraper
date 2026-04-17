# nasa_websocket_server.py
"""
NASA WEB SOCKET SERVER - Dengan CRUD dan Web Scraping
- WebSocket untuk real-time data
- CRUD operations (Create, Read, Update, Delete)
- Integrasi dengan NASA APOD scraper
- Tanpa XAMPP, murni Python
"""

import asyncio
import json
import os
import shutil
from datetime import datetime
from typing import Dict, List, Any
import websockets
from websockets.server import WebSocketServerProtocol
import requests
from bs4 import BeautifulSoup
import pandas as pd
from pathlib import Path

class NasaDataManager:
    """Manager untuk data NASA dengan CRUD operations"""
    
    def __init__(self):
        self.data_file = "nasa_data.json"
        self.images_dir = "nasa_images"
        self.data: List[Dict] = []
        self.load_data()
        
    def load_data(self):
        """Load data dari JSON file"""
        if os.path.exists(self.data_file):
            try:
                with open(self.data_file, 'r', encoding='utf-8') as f:
                    self.data = json.load(f)
            except:
                self.data = []
        else:
            self.data = []
    
    def save_data(self):
        """Save data ke JSON file"""
        with open(self.data_file, 'w', encoding='utf-8') as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False)
    
    def create(self, item: Dict) -> Dict:
        """Create new NASA data item"""
        # Generate ID if not exists
        if 'id' not in item:
            item['id'] = str(int(datetime.now().timestamp()))
        
        item['created_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        item['updated_at'] = item['created_at']
        self.data.append(item)
        self.save_data()
        return item
    
    def read_all(self) -> List[Dict]:
        """Read all data"""
        return self.data
    
    def read_one(self, item_id: str) -> Dict:
        """Read single data by ID"""
        for item in self.data:
            if item.get('id') == item_id:
                return item
        return None
    
    def update(self, item_id: str, updates: Dict) -> Dict:
        """Update data by ID"""
        for idx, item in enumerate(self.data):
            if item.get('id') == item_id:
                self.data[idx].update(updates)
                self.data[idx]['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.save_data()
                return self.data[idx]
        return None
    
    def delete(self, item_id: str) -> bool:
        """Delete data by ID"""
        for idx, item in enumerate(self.data):
            if item.get('id') == item_id:
                # Also delete image if exists
                if 'image_filename' in item:
                    image_path = os.path.join(self.images_dir, item['image_filename'])
                    if os.path.exists(image_path):
                        os.remove(image_path)
                del self.data[idx]
                self.save_data()
                return True
        return False
    
    def get_stats(self) -> Dict:
        """Get statistics about the data"""
        return {
            "total_items": len(self.data),
            "oldest_date": min([d.get('date', '9999') for d in self.data]) if self.data else None,
            "newest_date": max([d.get('date', '0000') for d in self.data]) if self.data else None,
            "last_updated": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }


class NasaScraperWebSocket:
    """WebSocket server dengan integrasi NASA scraper dan CRUD"""
    
    def __init__(self, host='localhost', port=8765):
        self.host = host
        self.port = port
        self.data_manager = NasaDataManager()
        self.active_clients = set()
        self.scraping_in_progress = False
        
    async def broadcast(self, message: Dict):
        """Broadcast message ke semua connected clients"""
        if self.active_clients:
            message_str = json.dumps(message)
            await asyncio.gather(
                *[client.send(message_str) for client in self.active_clients],
                return_exceptions=True
            )
    
    async def scrape_nasa_apod(self, count: int = 7) -> List[Dict]:
        """Scrape NASA APOD data"""
        if self.scraping_in_progress:
            return {"error": "Scraping already in progress"}
        
        self.scraping_in_progress = True
        await self.broadcast({
            "type": "scraping_started",
            "message": f"Starting NASA APOD scraping for {count} items..."
        })
        
        try:
            url = f"https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY&count={count}"
            response = requests.get(url, timeout=30)
            
            if response.status_code != 200:
                raise Exception(f"API returned status {response.status_code}")
            
            apod_data = response.json()
            new_items = []
            
            os.makedirs(self.data_manager.images_dir, exist_ok=True)
            
            for idx, item in enumerate(apod_data):
                await self.broadcast({
                    "type": "scraping_progress",
                    "current": idx + 1,
                    "total": len(apod_data),
                    "title": item.get('title', 'Unknown')
                })
                
                # Get image URL
                image_url = item.get('hdurl') or item.get('url', '')
                image_filename = None
                
                # Download image if exists
                if image_url:
                    try:
                        img_response = requests.get(image_url, timeout=30)
                        if img_response.status_code == 200:
                            # Extract file extension
                            ext = image_url.split('.')[-1].split('?')[0]
                            if ext.lower() not in ['jpg', 'jpeg', 'png', 'gif']:
                                ext = 'jpg'
                            
                            image_filename = f"nasa_{item.get('date', '').replace('-', '_')}.{ext}"
                            image_path = os.path.join(self.data_manager.images_dir, image_filename)
                            
                            with open(image_path, 'wb') as f:
                                f.write(img_response.content)
                    except Exception as e:
                        print(f"Error downloading image: {e}")
                        image_filename = None
                
                # Create record
                record = {
                    "title": item.get('title', 'Untitled'),
                    "image_url": image_url,
                    "image_filename": image_filename,
                    "date": item.get('date', ''),
                    "explanation": item.get('explanation', '')[:500],
                    "copyright": item.get('copyright', 'Public Domain'),
                    "media_type": item.get('media_type', 'image'),
                    "service_version": item.get('service_version', 'v1')
                }
                
                # Add to database
                created_item = self.data_manager.create(record)
                new_items.append(created_item)
                
                await asyncio.sleep(0.5)  # Small delay to avoid overwhelming
            
            await self.broadcast({
                "type": "scraping_complete",
                "message": f"Successfully scraped {len(new_items)} NASA APOD images",
                "data": new_items
            })
            
            return new_items
            
        except Exception as e:
            error_msg = f"Scraping error: {str(e)}"
            await self.broadcast({
                "type": "scraping_error",
                "message": error_msg
            })
            raise Exception(error_msg)
        finally:
            self.scraping_in_progress = False
    
    async def handle_message(self, websocket: WebSocketServerProtocol, message: str):
        """Handle incoming WebSocket messages"""
        try:
            data = json.loads(message)
            action = data.get('action')
            
            # CRUD Operations
            if action == 'get_all':
                response = {
                    "type": "data_list",
                    "data": self.data_manager.read_all(),
                    "stats": self.data_manager.get_stats()
                }
                await websocket.send(json.dumps(response))
            
            elif action == 'get_one':
                item_id = data.get('id')
                item = self.data_manager.read_one(item_id)
                response = {
                    "type": "data_item",
                    "data": item,
                    "found": item is not None
                }
                await websocket.send(json.dumps(response))
            
            elif action == 'create':
                new_item = self.data_manager.create(data.get('data', {}))
                await self.broadcast({
                    "type": "item_created",
                    "data": new_item,
                    "message": f"New item created: {new_item.get('title')}"
                })
            
            elif action == 'update':
                item_id = data.get('id')
                updates = data.get('data', {})
                updated = self.data_manager.update(item_id, updates)
                if updated:
                    await self.broadcast({
                        "type": "item_updated",
                        "data": updated,
                        "message": f"Item updated: {updated.get('title')}"
                    })
                else:
                    await websocket.send(json.dumps({
                        "type": "error",
                        "message": f"Item with id {item_id} not found"
                    }))
            
            elif action == 'delete':
                item_id = data.get('id')
                deleted = self.data_manager.delete(item_id)
                if deleted:
                    await self.broadcast({
                        "type": "item_deleted",
                        "id": item_id,
                        "message": f"Item {item_id} deleted"
                    })
                else:
                    await websocket.send(json.dumps({
                        "type": "error",
                        "message": f"Item with id {item_id} not found"
                    }))
            
            elif action == 'start_scraping':
                count = data.get('count', 7)
                await self.scrape_nasa_apod(count)
            
            elif action == 'get_stats':
                response = {
                    "type": "stats",
                    "stats": self.data_manager.get_stats()
                }
                await websocket.send(json.dumps(response))
            
            elif action == 'export_csv':
                # Export to CSV
                df = pd.DataFrame(self.data_manager.read_all())
                csv_file = f"nasa_export_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
                df.to_csv(csv_file, index=False)
                response = {
                    "type": "export_complete",
                    "file": csv_file,
                    "message": f"Data exported to {csv_file}"
                }
                await websocket.send(json.dumps(response))
            
            else:
                await websocket.send(json.dumps({
                    "type": "error",
                    "message": f"Unknown action: {action}"
                }))
                
        except json.JSONDecodeError:
            await websocket.send(json.dumps({
                "type": "error",
                "message": "Invalid JSON format"
            }))
        except Exception as e:
            await websocket.send(json.dumps({
                "type": "error",
                "message": f"Server error: {str(e)}"
            }))
    
    async def handle_client(self, websocket: WebSocketServerProtocol, path: str):
        """Handle new WebSocket client connection"""
        self.active_clients.add(websocket)
        client_id = id(websocket)
        print(f"✅ Client connected: {client_id}")
        
        try:
            # Send initial data
            await websocket.send(json.dumps({
                "type": "connected",
                "message": "Connected to NASA WebSocket Server",
                "stats": self.data_manager.get_stats(),
                "total_items": len(self.data_manager.read_all())
            }))
            
            # Listen for messages
            async for message in websocket:
                await self.handle_message(websocket, message)
                
        except websockets.exceptions.ConnectionClosed:
            print(f"❌ Client disconnected: {client_id}")
        except Exception as e:
            print(f"⚠️ Error with client {client_id}: {e}")
        finally:
            self.active_clients.discard(websocket)
    
    async def start_server(self):
        """Start the WebSocket server"""
        print("=" * 60)
        print("🚀 NASA WebSocket Server with CRUD Operations")
        print("=" * 60)
        print(f"📡 WebSocket server running at: ws://{self.host}:{self.port}")
        print(f"📁 Data file: {self.data_manager.data_file}")
        print(f"🖼️  Images directory: {self.data_manager.images_dir}")
        print(f"📊 Current data count: {len(self.data_manager.read_all())}")
        print("=" * 60)
        print("\n💡 Client dapat mengirim actions:")
        print("  - get_all, get_one, create, update, delete")
        print("  - start_scraping, get_stats, export_csv")
        print("=" * 60)
        print("\n✨ Server siap menerima koneksi...\n")
        
        async with websockets.serve(self.handle_client, self.host, self.port):
            await asyncio.Future()  # Run forever


# Simple HTTP Server untuk web interface
from http.server import HTTPServer, SimpleHTTPRequestHandler
import threading

class WebInterfaceHandler(SimpleHTTPRequestHandler):
    """Handler untuk web interface"""
    
    def end_headers(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        super().end_headers()
    
    def do_GET(self):
        if self.path == '/':
            self.path = '/web_interface.html'
        return SimpleHTTPRequestHandler.do_GET(self)


def start_web_interface(port=8000):
    """Start web interface on separate thread"""
    handler = WebInterfaceHandler
    httpd = HTTPServer(("localhost", port), handler)
    print(f"🌐 Web interface available at: http://localhost:{port}")
    httpd.serve_forever()


async def main():
    # Start WebSocket server
    ws_server = NasaScraperWebSocket(host='localhost', port=8765)
    
    # Start web interface in separate thread
    web_thread = threading.Thread(target=start_web_interface, args=(8000,), daemon=True)
    web_thread.start()
    
    # Start WebSocket server
    await ws_server.start_server()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n🛑 Server stopped by user")
        print("👋 Goodbye!")