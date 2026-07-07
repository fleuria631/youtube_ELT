import requests
import json
import os
from dotenv import load_dotenv


load_dotenv(dotenv_path="./.env")
API_KEY = os.getenv("API_KEY")

CHANNEL_HANDLE = "MrBeast"

def get_playlistID():
    try : 
        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLE}&key={API_KEY}" 
        
        response = requests.get(url)
        response.raise_for_status()
        #print(response)

        data = response.json()

        #print (json.dumps(data, indent=4))
        CHANNEL_ITEM =data["items"][0]
        CHANNEL_PLAYLISTID = CHANNEL_ITEM ["contentDetails"]["relatedPlaylists"]
        print (CHANNEL_PLAYLISTID)

        #return CHANNEL_PLAYLISTID
    
    except requests.exceptions.RequestException as e:
        raise e 
    
if __name__ == "__main__":
    get_playlistID()
