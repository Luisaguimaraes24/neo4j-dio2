import os
from neo4j import GraphDatabase, AsyncGraphDatabase
from dotenv import load_dotenv

load_dotenv()

def get_driver():
    uri = os.getenv("NEO4J_URI")
    user = os.getenv("NEO4J_USERNAME")
    pwd = os.getenv("NEO4J_PASSWORD")
    return GraphDatabase.driver(uri, auth=(user, pwd))

def get_async_driver():
    """Driver assíncrono para ingest paralelo."""
    uri = os.getenv("NEO4J_URI")
    user = os.getenv("NEO4J_USERNAME")
    pwd = os.getenv("NEO4J_PASSWORD")
    return AsyncGraphDatabase.driver(uri, auth=(user, pwd))

def get_db():
    return os.getenv("NEO4J_DATABASE", "neo4j")