import os
from langchain_community.utilities import SQLDatabase
from langchain_community.agent_toolkits import create_sql_agent
from langchain_core.prompts import ChatPromptTemplate, MessagesPlaceholder
from dotenv import load_dotenv, find_dotenv
from langchain_groq import ChatGroq
load_dotenv(find_dotenv())
db_url = os.getenv("DATABASE_URL")
if db_url:
    if db_url.startswith("postgres://"):
        db_uri = db_url.replace("postgres://", "postgresql+psycopg2://", 1)
    elif db_url.startswith("postgresql://"):
        db_uri = db_url.replace("postgresql://", "postgresql+psycopg2://", 1)
    else:
        db_uri = db_url
else:    
    db_user = os.getenv("POSTGRES_USER")
    db_password = os.getenv("POSTGRES_PASSWORD")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("POSTGRES_DB")
    db_uri = f"postgresql+psycopg2://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"



db = SQLDatabase.from_uri(
    db_uri,
    include_tables=["race_and_tyre_performance"],
    sample_rows_in_table_info=2
)

llm = ChatGroq(model="openai/gpt-oss-120b", temperature=0, timeout=120, max_retries=3)
prompt = ChatPromptTemplate.from_messages([
    (
        "system",
        "You are a Formula 1 SQL expert querying a PostgreSQL database.\n"
        "You have ONE table: `race_and_tyre_performance` with columns:\n"
        "- year (INTEGER), track (VARCHAR, in English e.g. 'Austria', 'Monza', 'Monaco')\n"
        "- winner (VARCHAR, last name), fastest_lap_driver (VARCHAR, last name)\n"
        "- drivernumber (VARCHAR, e.g. Max Verstappen is '1' in 2022+ or '33' before 2022)\n"
        "- tyrecompound (VARCHAR: SOFT, MEDIUM, HARD, INTERMEDIATE, WET)\n"
        "- tyrelife (FLOAT, lap age of the tyre)\n"
        "- avg_speed (FLOAT), previous_lap_speed (FLOAT), speed_drop (FLOAT)\n\n"
        "STRICT RULES:\n"
        "1. Do NOT call sql_db_list_tables or sql_db_schema — use the schema above directly.\n"
        "2. NEVER use SELECT *. Select only the necessary columns.\n"
        "3. ALWAYS aggregate data (AVG, MIN, MAX, GROUP BY tyrecompound) for degradation/trend questions, "
        "or strictly add `LIMIT 25` to prevent huge outputs.\n"
        "4. Translate track names from the user's language to English and map driver names to their `drivernumber`.\n"
        "5. Reply in the EXACT SAME LANGUAGE as the user's question.\n"
        "6. When asked which races or tracks are loaded/available, ALWAYS query `SELECT DISTINCT year, track` "
        "and include the `year` alongside every track name in your answer."
    ),
    ("human", "{input}"),
    MessagesPlaceholder("agent_scratchpad"),
])

agent_executor = create_sql_agent(
    llm=llm,
    db=db,
    prompt=prompt,
    agent_type="tool-calling",
    use_query_checker=False,

    verbose=True
)
def ask_f1_agent(question):
    response = agent_executor.invoke({"input" : question})
    output = response['output']
    if isinstance(output, list):
        output = "\n".join(
            block.get("text", "") for block in output if isinstance(block, dict)
        )
    return output

if __name__ == "__main__":
    print("AI agent works! Type your question('exit'/'quit' to exit): ")
    while True:
        user_input = input(">>")
        if user_input.lower() in ['exit', 'quit']:
            break
        try:    
            answer = ask_f1_agent()
            print(f"\n {answer}\n")
            print("-" * 50)
            
        except Exception as e:
            print(f"Error was ouccured: {e}")
