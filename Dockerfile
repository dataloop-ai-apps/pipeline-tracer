FROM hub.dataloop.ai/dtlpy-runner-images/cpu:python3.11_opencv

RUN ${DL_PYTHON_EXECUTABLE} -m pip install --no-cache-dir \
    fastapi==0.141.1 \
    uvicorn==0.52.4 \
    langsmith==0.11.2
