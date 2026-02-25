import chromadb
from chromadb.config import Settings as ChromaSettings

class SchemaRAG:
    def __init__(self, collection_name="table_schema", persist_dir=".chromadb"):
        self.client = chromadb.Client(ChromaSettings(persist_directory=persist_dir))
        self.collection = self.client.get_or_create_collection(collection_name)

    def add_table_schema(self, table_name, columns, description=None):
        doc = f"Table: {table_name}\nColumns: {', '.join(columns)}"
        if description:
            doc += f"\nDescription: {description}"
        self.collection.add(documents=[doc], ids=[table_name])

    def search(self, query, top_k=5):
        results = self.collection.query(query_texts=[query], n_results=top_k)
        return results["documents"]

    def get_top_tables_for_query(self, user_query, top_k=5):
        docs = self.search(user_query, top_k=top_k)
        return [doc.split("\n")[0].replace("Table: ","") for doc in docs]
