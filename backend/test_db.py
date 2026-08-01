import asyncio
import sys
sys.path.insert(0, '.')

from database import init_db, get_or_create_doc, get_operations_since

async def test_db():
    print("Testing database...")
    await init_db()
    print("init_db OK")
    
    doc_id = await get_or_create_doc("test123")
    print(f"get_or_create_doc OK: {doc_id}")
    
    ops = await get_operations_since("test123")
    print(f"get_operations_since OK: {len(ops)} ops")
    
    print("All DB tests passed!")

if __name__ == "__main__":
    asyncio.run(test_db())
