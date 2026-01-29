# -*- coding: utf-8 -*-
from flask import Flask

app = Flask(__name__)

@app.route('/')
def hello():
    return 'Hello World!'

if __name__ == '__main__':
    print("Starting Flask on port 8008...")
    app.run(debug=False, port=8008, host='0.0.0.0', threaded=True)
