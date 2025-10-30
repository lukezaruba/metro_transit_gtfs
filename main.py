import asyncio
from datetime import datetime
from typing import List, Optional, TypedDict

import requests
from tornado.ioloop import IOLoop
from tornado.web import Application, RequestHandler

import gtfs_realtime_pb2

# Constants
URL = "https://svc.metrotransit.org/mtgtfs/vehiclepositions.pb"
VEHICLE_LOCATIONS = {"lastUpdated": None, "vehicles": []}


# Types
class VehicleLocation(TypedDict):
    vehicleId: str
    latitude: Optional[float]
    longitude: Optional[float]
    timestamp: str
    route: Optional[str]


class DataStore(TypedDict):
    lastUpdated: str
    vehicles: List[VehicleLocation]


# Data processing functions
async def fetch_data() -> DataStore:
    """
    Makes request, parses, filters, and formats into list of vehicle locations.

    Returns:
        DataStore: The in memory format for storing data.

    DataStore schema:
        {
            "lastUpdated": str,
            "vehicles": [
                {
                    "vehicleId": str,
                    "latitude": float,
                    "longitude": float,
                    "timestamp": int,
                    "route": str
                }
            ]
        }
    """
    # Get current timestamp
    now = datetime.now()
    current_datetime = now.strftime("%Y-%m-%d %H:%M:%S")

    # Let's try everything in this block and see if it works
    try:
        # Make the request
        response = requests.get(URL)

        # Parse PBF to python
        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString(response.content)

    # If it didn't work, let's do this
    except Exception:
        return {"lastUpdated": current_datetime, "vehicles": None}

    # An empty list to store the cleaned data
    new_vehicles = []

    # Loop through each record in the output
    for entity in feed.entity:
        # Let's try everything in this block and see if it works
        try:
            # Check if the fields exist for the attributes we want
            # Get them if they do, handle accordingly if they don't
            vehicle = entity.vehicle
            latitude = (
                vehicle.position.latitude if vehicle.HasField("position") else None
            )
            longitude = (
                vehicle.position.longitude if vehicle.HasField("position") else None
            )
            route = vehicle.trip.route_id if vehicle.HasField("trip") else None
            ts, vid = entity.id.split("_")

            # Make sure the location is valid and then add to our vehicle list
            if latitude != 0 and longitude != 0:
                new_vehicles.append(
                    {
                        "vehicleId": vid,
                        "latitude": latitude,
                        "longitude": longitude,
                        "timestamp": ts,
                        "route": route,
                    }
                )
        # If it didn't work, let's do this
        except Exception:
            pass

    # Return all the new data
    return {"lastUpdated": current_datetime, "vehicles": new_vehicles}


async def update_store(new_store: DataStore) -> None:
    """
    This function updates the global in-memory data store.

    Args:
        new_store (DataStore): Output from fetch_data function
    """
    global VEHICLE_LOCATIONS
    VEHICLE_LOCATIONS = new_store


# Web server
class RootHandler(RequestHandler):
    def get(self):
        """Handles GET requests to the root (/)"""
        # Log out some info
        print("[INFO]: Request received to /")

        # Set the header to let the client know we're giving back JSON
        self.set_header("Content-Type", "application/json")

        # Write the JSON message we want to send
        self.write({"message": "GTFS Realtime API - In-memory demo"})


class VehiclesHandler(RequestHandler):
    def get(self):
        """Handles GET requests to the vehicles route (/vehicles)"""
        # Log out some info
        print("[INFO]: Request received to /vehicles")

        # Set the header to let the client know we're giving back JSON
        self.set_header("Content-Type", "application/json")

        # Check if we have data
        if VEHICLE_LOCATIONS["vehicles"] is None:
            # If not, return an error
            self.set_status(503)
            self.write({"error": "Service unavailable"})
        # Otherwise, send the JSON message we want to send
        else:
            self.write(VEHICLE_LOCATIONS)


class MapHandler(RequestHandler):
    def get(self):
        """Handles GET requests to the map route (/map)"""
        # Log out some info
        print("[INFO]: Request received to /map")

        # Set the header to let the client know we're giving back HTML
        self.set_header("Content-Type", "text/html")

        # Try rendering the map
        try:
            # Render the HTML page we want to send
            self.render("index.html")
        # Otherwise, return an error
        except Exception:
            self.set_status(500)
            self.write("<h1>Internal Server Error</h1>")


async def update_loop():
    """Fetches data and updates data store every 30 seconds."""
    while True:
        new_locations = await fetch_data()
        await update_store(new_locations)
        await asyncio.sleep(30)


def make_app() -> Application:
    """
    Creates tornado app, with given routes/handlers.

    Returns:
        Application: The tornado applicaiton to run
    """
    return Application(
        [(r"/", RootHandler), (r"/vehicles", VehiclesHandler), (r"/map", MapHandler)]
    )


# When we run this file, do this
if __name__ == "__main__":
    # Make the app, and have it listen on port 8080
    app = make_app()
    app.listen(8080)
    print("API running at http://localhost:8080")

    # Start our infinite loop in the background to refresh the locations every 30 seconds
    loop = asyncio.get_event_loop()
    loop.create_task(update_loop())

    IOLoop.current().start()
