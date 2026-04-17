import requests
from bs4 import BeautifulSoup
import pandas as pd
import json
import os
from datetime import datetime
from urllib.parse import urljoin

class NasaScraper:
    def __init__(self):
        self.images_dir = "nasa_images"
        os.makedirs(self.images_dir, exist_ok=True)
    
    def get_nasa_data(self):
        print("🌌 Fetching NASA APOD...")
        url = "https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY&count=7"
        r = requests.get(url)
        return r.json()
    
    def scrape(self):
        apod_data = self.get_nasa_data()
        data = []
        
        for item in apod_data:
            record = {
                "title": item["title"],
                "image_url": item["hdurl"] or item["url"],
                "date": item["date"],
                "explanation": item["explanation"][:150] + "...",
                "scraped_at": datetime.now().strftime("%Y-%m-%d %H:%M")
            }
            data.append(record)
            
            # Download image
            if record["image_url"]:
                filename = f"nasa_{item['date'].replace('-','_')}.jpg"
                try:
                    img_r = requests.get(record["image_url"])
                    with open(os.path.join(self.images_dir, filename), "wb") as f:
                        f.write(img_r.content)
                except:
                    pass
        
        return data
    
    def save(self, data):
        # JSON
        with open("nasa_data.json", "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        
        # CSV
        df = pd.DataFrame(data)
        df.to_csv("nasa_data.csv", index=False)
        
        print(f"✅ {len(data)} NASA images scraped!")
        print("📁 nasa_data.json + nasa_data.csv + nasa_images/")

def main():
    scraper = NasaScraper()
    data = scraper.scrape()
    scraper.save(data)
    print("🎉 NASA PROJECT COMPLETE!")

if __name__ == "__main__":
    main()