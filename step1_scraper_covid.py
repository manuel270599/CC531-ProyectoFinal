import urllib.request, json, os, ssl, subprocess

ctx = ssl._create_unverified_context()
api_url = "https://www.datosabiertos.gob.pe/api/3/action/package_show?id=b44c937b-7f6d-4165-be78-f7d55651ee28"

req_api = urllib.request.Request(api_url, headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'})
data = json.loads(urllib.request.urlopen(req_api, context=ctx).read().decode('utf-8'))
resources = data['result'][0]['resources'] if isinstance(data['result'], list) else data['result']['resources']

csv_url = next(r['url'] for r in resources if r.get('format', '').upper() == 'DATA')
print("URL extraída vía Web Scraping API:", csv_url)

# Descarga con cabeceras completas de navegador (curl -L)
cmd = [
    "curl", "-L", "-k",
    "-H", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "-H", "Referer: https://www.datosabiertos.gob.pe/",
    "-o", "/tmp/fallecidos_covid.csv",
    csv_url
]
subprocess.run(cmd, check=True)
print("Descarga completada. Tamaño:", os.path.getsize("/tmp/fallecidos_covid.csv"), "bytes")
