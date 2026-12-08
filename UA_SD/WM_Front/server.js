//WM_Front, servira la pagina y reenviara las peticiones a la Central
//Forma de usar: node server.js <puerto> <url_api_central>

const http = require("http");
const fs = require("fs");
const path = require("path");
const PUERTO = parseInt(process.argv[2] || "3000", 10);
const API = (process.argv[3] || "https://localhost:5001").replace(/\/$/, "");

http
    .createServer(async (req, res) => {
        // Las peticiones a la API se reenvian tal cual, pero solo el GET y solo si estan bajo /api/v1/
        if (req.url.startsWith("/api/")) {
            if (req.method !== "GET" || !req.url.startsWith("/api/v1/")) {
                res.writeHead(405);

                return res.end("solo GET /api/v1/...");
            }

            try {
                const r = await fetch(API + req.url, { signal: AbortSignal.timeout(3000) });
                res.writeHead(r.status, { "Content-Type": "application/json" });

                return res.end(await r.text());
            }

            catch (e) {
                res.writeHead(502, { "Content-Type": "application/json" });
                return res.end(JSON.stringify({ error: "API_Central no disponible" }));
            }
        }


        // Cualquier otra ruta devuelve la pagina
        fs.readFile(path.join(__dirname, "public", "index.html"), (err, data) => {
            if (err) {
                res.writeHead(500);

                return res.end("falta public/index.html");
            }

            res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
            res.end(data);

        });
    })

    .listen(PUERTO, () => console.log(`Front en http://0.0.0.0:${PUERTO}  ->  API_Central ${API}`));
