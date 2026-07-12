from flask import Flask, jsonify, render_template_string
from pymongo import MongoClient
import os

app = Flask(__name__)
client = MongoClient("mongodb://admin:SecurePass123!@mongodb:27017/")
db = client["bigdata"]

INDEX_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>NSL-KDD Analytics Dashboard</title>
    <style>
        body { font-family: Arial; margin: 20px; background: #f5f5f5; }
        h1 { color: #333; }
        table { border-collapse: collapse; width: 100%; margin: 15px 0; background: #fff; }
        th, td { padding: 10px; text-align: left; border-bottom: 1px solid #ddd; }
        th { background: #4CAF50; color: white; }
        tr:hover { background: #f1f1f1; }
        .card { background: #fff; padding: 15px; margin: 15px 0; border-radius: 5px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        .nav { margin: 15px 0; }
        .nav a { padding: 8px 16px; background: #4CAF50; color: white; text-decoration: none; border-radius: 3px; margin-right: 10px; }
        .nav a:hover { background: #45a049; }
    </style>
</head>
<body>
    <h1>NSL-KDD Analytics Dashboard</h1>
    <div class="nav">
        <a href="/">Home</a>
        <a href="/categories">Attack Categories</a>
        <a href="/samples">Sample Records</a>
        <a href="/api/categories">API: Categories</a>
    </div>
    <div class="card">
        <h2>Dataset Overview</h2>
        <p><strong>Dataset:</strong> {{ meta.dataset }}</p>
        <p><strong>Test Samples:</strong> {{ meta.test_samples }}</p>
        <p><strong>Attack Classes:</strong> {{ meta.classes }}</p>
        <p><strong>Categories:</strong> {{ meta.categories }}</p>
    </div>
    <div class="card">
        <h2>Attack Category Distribution</h2>
        <table>
            <tr><th>Category</th><th>Count</th><th>Percentage</th></tr>
            {% for cat in categories %}
            <tr>
                <td>{{ cat.category }}</td>
                <td>{{ cat.count }}</td>
                <td>{{ cat.percentage }}%</td>
            </tr>
            {% endfor %}
        </table>
    </div>
</body>
</html>
"""

@app.route("/")
def index():
    meta = db["metadata"].find_one()
    categories = list(db["analytics"].find().sort("count", -1))
    for c in categories:
        c["_id"] = str(c["_id"])
    return render_template_string(INDEX_HTML, meta=meta, categories=categories)

@app.route("/categories")
def categories():
    data = list(db["analytics"].find().sort("count", -1))
    rows = "".join(
        f"<tr><td>{d['category']}</td><td>{d['count']}</td><td>{d['percentage']}%</td></tr>"
        for d in data
    )
    return f"""
    <html><body style="font-family:Arial;margin:20px">
    <h1>Attack Categories</h1>
    <a href="/" style="padding:8px 16px;background:#4CAF50;color:white;text-decoration:none;border-radius:3px">Back</a>
    <table border="1" cellpadding="8" style="margin-top:15px;border-collapse:collapse">
    <tr style="background:#4CAF50;color:white"><th>Category</th><th>Count</th><th>Percentage</th></tr>
    {rows}
    </table></body></html>
    """

@app.route("/samples")
def samples():
    data = list(db["samples"].find().limit(50))
    rows = "".join(
        f"<tr><td>{d['label']}</td><td>{'Attack' if d['is_attack'] else 'Normal'}</td>"
        f"<td>{d['protocol_type']}</td><td>{d['service']}</td><td>{d['flag']}</td>"
        f"<td>{d['src_bytes']}</td><td>{d['dst_bytes']}</td><td>{d['difficulty']}</td></tr>"
        for d in data
    )
    return f"""
    <html><body style="font-family:Arial;margin:20px">
    <h1>Sample Records (first 50)</h1>
    <a href="/" style="padding:8px 16px;background:#4CAF50;color:white;text-decoration:none;border-radius:3px">Back</a>
    <table border="1" cellpadding="5" style="margin-top:15px;border-collapse:collapse;font-size:12px">
    <tr style="background:#4CAF50;color:white">
    <th>Label</th><th>Type</th><th>Protocol</th><th>Service</th><th>Flag</th><th>Src Bytes</th><th>Dst Bytes</th><th>Difficulty</th></tr>
    {rows}
    </table></body></html>
    """

@app.route("/api/categories")
def api_categories():
    data = list(db["analytics"].find({}, {"_id": 0}).sort("count", -1))
    return jsonify(data)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
