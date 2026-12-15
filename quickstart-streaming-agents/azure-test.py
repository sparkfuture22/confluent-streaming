from azure.identity import DefaultAzureCredential, get_bearer_token_provider
from openai import OpenAI

endpoint = "https://deeplearningleader-6734-resource.services.ai.azure.com/openai/v1"
deployment_name = "gpt-5-mini"
#endpoint = "https://deeplearningleader-6734-resource.openai.azure.com/openai/deployments/gpt-5-mini/chat/completions?api-version=2024-08-01-preview"

token_provider = get_bearer_token_provider(DefaultAzureCredential(), "https://ai.azure.com/.default")

client = OpenAI(
    base_url=endpoint,
    api_key=token_provider
)

response = client.responses.create(
    model=deployment_name,
    input="What is the capital of France?",
)

print(response.model_dump_json(indent=2))
print("")
#response.output_text      # SDK helper property
print(f"answer sdk helper property response.output_text: {response.output_text}")



#response_json = response.model_dump()
#answer_text = "".join(
#     content["text"]
#     for item in response_json["output"]
#     if item.get("type") == "message"
#     for content in item.get("content", [])
#     if content.get("type") == "output_text"
#)
#print(f"answer: {answer_text}")

response_json = response.model_dump()
texts = []
for item in response_json["output"]:
    if item.get("type") == "message":
        for content in item.get("content", []):
            if content.get("type") == "output_text":
                texts.append(content["text"])
answer_text = "".join(texts)
print(f"answer from json: {answer_text}")
