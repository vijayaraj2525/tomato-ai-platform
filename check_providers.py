import os
import httpx
from dotenv import load_dotenv

load_dotenv(override=True)

providers = [
    {
        "name": "OpenAI",
        "url": "https://api.openai.com/v1/chat/completions",
        "key": os.getenv("OPENAI_API_KEY"),
        "model": os.getenv("OPENAI_MODEL", "gpt-4o-mini")
    },
    {
        "name": "Gemini",
        "url": (
            "https://generativelanguage.googleapis.com/"
            "v1beta/openai/chat/completions"
        ),
        "key": os.getenv("GEMINI_API_KEY"),
        "model": os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
    }
]

for provider in providers:

    print("\n" + "=" * 60)
    print("Provider:", provider["name"])
    print("Model:", provider["model"])
    print("API key configured:", bool(provider["key"]))

    if not provider["key"]:
        print("ERROR: Missing API key")
        continue

    try:
        response = httpx.post(
            provider["url"],
            headers={
                "Authorization": "Bearer " + provider["key"],
                "Content-Type": "application/json"
            },
            json={
                "model": provider["model"],
                "messages": [
                    {
                        "role": "user",
                        "content": "Reply with Hello Tomato."
                    }
                ]
            },
            timeout=45
        )

        print("HTTP Status:", response.status_code)

        if response.status_code == 200:
            print("SUCCESS")
            print(
                response.json()["choices"][0]["message"]["content"]
            )
        else:
            error = response.text.replace(
                provider["key"], "[REDACTED]"
            )
            print("ERROR:", error)

    except Exception as error:
        print("Exception type:", type(error).__name__)
        print("Provider connection failed.")

print("\nProvider diagnostic completed.")
