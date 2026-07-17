from fastapi import FastAPI

app = FastAPI()


@app.get("/")
def root_get():
    return {"message": "Hello, World"}

@app.post("/echo", status_code=201)
def root_post(data: dict) -> dict:
    return data


if __name__ == '__main__':
    import uvicorn
    uvicorn.run(app, port=9001)
