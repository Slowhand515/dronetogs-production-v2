# DroneTogs Production Optimized

Deploy on Render with:
- Environment: Node
- Build Command: npm install
- Start Command: npm start

Test after deploy:
- /health
- /api/test-weather
- /api/nearby?lat=40.6413&lon=-73.7781

This version adds:
- server-side METAR/TAF caching
- parsed cache reuse
- stale-if-error behavior
- nearest-station ranking
- AviationWeather station metadata cache
- city/state display beside ICAO IDs
