
from pymongo import MongoClient
from pymongo.server_api import ServerApi

uri = "mongodb+srv://sparkfuture21_db_user:HsP02qHwOAMPC64E@streaming-agents-vector.nrwln5u.mongodb.net/?appName=streaming-agents-vector"

# Create a new client and connect to the server
client = MongoClient(uri, server_api=ServerApi('1'))

# Send a ping to confirm a successful connection
try:
    client.admin.command('ping')
    print("Pinged your deployment. You successfully connected to MongoDB!")
except Exception as e:
    print(e)