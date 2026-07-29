from sqlalchemy import text, create_engine
engine = create_engine("sqlite:///:memory:")
stmt = text("SELECT * FROM users WHERE name = :name")
stmt = stmt.bindparams(name="O'Connor")
compiled = stmt.compile(engine, compile_kwargs={"literal_binds": True})
print("Compiled:", str(compiled))
