using Microsoft.AspNetCore.SignalR;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Caching.Memory;
using System.Text.Json;
using System.Net.Http.Headers;
using System.Text;

var builder = WebApplication.CreateBuilder(args);

// Sumber data gratis: OpenSky (primer) + adsb.fi (fallback, tanpa API key).
// Kredensial OpenSky tidak ditulis di sini; pakai user-secrets atau env OpenSky__Username / OpenSky__Password.
var openSkyUser = builder.Configuration["OpenSky:Username"] ?? "";
var openSkyPass = builder.Configuration["OpenSky:Password"] ?? "";
if (string.IsNullOrEmpty(openSkyUser))
{
    Console.WriteLine("Warning: kredensial OpenSky kosong. Mode OpenSky akan memakai kuota anonymous (400 kredit/hari).");
}

var flightDataOptions = builder.Configuration.GetSection("FlightData").Get<FlightDataOptions>() ?? new FlightDataOptions();
Console.WriteLine($"Flight data: provider={flightDataOptions.Provider}, interval={flightDataOptions.PollIntervalSeconds}s, coverage points={flightDataOptions.ResolvePoints().Count}");

builder.Services.AddControllers();
builder.Services.AddSignalR();
builder.Services.AddSingleton(flightDataOptions);

// Registrasi HttpClient dengan Basic Auth
builder.Services.AddHttpClient<OpenSkyService>(client =>
{
    if (!string.IsNullOrEmpty(openSkyUser))
    {
        var authValue = Convert.ToBase64String(Encoding.ASCII.GetBytes($"{openSkyUser}:{openSkyPass}"));
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", authValue);
    }
    client.DefaultRequestHeaders.Add("User-Agent", "Citilink-Ops-Monitoring-Tesis");
    client.Timeout = TimeSpan.FromSeconds(25);
});

builder.Services.AddHttpClient<AdsbFiService>(client =>
{
    client.BaseAddress = new Uri("https://opendata.adsb.fi/");
    client.DefaultRequestHeaders.Add("User-Agent", "Citilink-OCC-Research/1.0");
    client.Timeout = TimeSpan.FromSeconds(25);
});

builder.Services.AddMemoryCache();
builder.Services.AddHttpClient<RouteService>(client =>
{
    client.BaseAddress = new Uri("https://api.adsbdb.com/");
    client.DefaultRequestHeaders.Add("User-Agent", "Citilink-OCC-Research/1.0");
    client.Timeout = TimeSpan.FromSeconds(10);
});

builder.Services.AddSingleton<FlightDataFeed>();
builder.Services.AddSingleton<AircraftRepository>();
builder.Services.AddHostedService<FlightWorker>();

var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();
app.MapControllers();
app.MapHub<FlightHub>("/hub/flights");
app.MapGet("/api/flights", () => FlightFeed.Snapshot());
app.MapGet("/api/source", (FlightDataFeed feed) => feed.Status());
app.MapGet("/api/route", async (string callsign, RouteService routes, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(callsign) || callsign.Length > 10)
        return Results.Json(new { error = "callsign required (max 10 chars)" }, statusCode: 400);

    var route = await routes.LookupAsync(callsign, ct);
    return Results.Json(route, statusCode: route == null ? 404 : 200);
});

app.Run();

// --- MODELS ---

public record OpenSkyResponse(long time, List<object[]> states);

public class FlightHub : Hub { }

// Snapshot terakhir agar dashboard langsung terisi saat halaman dibuka.
public static class FlightFeed
{
    private static List<AircraftPosition> _latest = new();

    public static void Publish(List<AircraftPosition> flights) => Volatile.Write(ref _latest, flights);

    public static List<AircraftPosition> Snapshot() => Volatile.Read(ref _latest);
}

public class AircraftPosition
{
    public long Id { get; set; }
    public string Icao24 { get; set; } = string.Empty;
    public string CallSign { get; set; } = string.Empty;
    public double? Latitude { get; set; }
    public double? Longitude { get; set; }
    public double? Altitude { get; set; }
    public double? GeoAltitude { get; set; }
    public double? Velocity { get; set; }
    public double? VerticalRate { get; set; }
    public bool OnGround { get; set; }
    public string? Squawk { get; set; }
    public string? OriginCountry { get; set; }
    public DateTime Timestamp { get; set; }
    public double? Heading { get; set; }
    public FlightDecision? Decision { get; set; }
}

public class FlightState
{
    public AircraftPosition LastPosition { get; set; } = null!;
    public DateTime LastSeen { get; set; }
    public DateTime? OnGroundSince { get; set; }
    public string? LastDecisionKey { get; set; }
    public List<FlightSample> History { get; } = new();
}

public class FlightSample
{
    public DateTime Time { get; set; }
    public double Lat { get; set; }
    public double Lon { get; set; }
    public double Altitude { get; set; }
    public bool OnGround { get; set; }
}

public class FlightDecision
{
    public string Level { get; set; } = "NORMAL";
    public int RiskScore { get; set; }
    public string Key { get; set; } = "NOMINAL";
    public string Headline { get; set; } = "Nominal operations";
    public List<string> Reasons { get; set; } = new();
    public List<string> Actions { get; set; } = new();
    public string Impact { get; set; } = "No immediate action required.";
    public DateTime GeneratedAt { get; set; }
}

// --- SERVICES ---

public class AircraftRepository
{
    private readonly string _conn;
    public AircraftRepository(IConfiguration config)
    {
        _conn = config.GetConnectionString("Default") ?? string.Empty;
    }

    public async Task InsertBulk(IEnumerable<AircraftPosition> data)
    {
        using var conn = new SqlConnection(_conn);
        var sql = @"INSERT INTO aircraft_positions 
                    (icao24, callsign, latitude, longitude, altitude, velocity, timestamp, heading)
                    VALUES (@Icao24, @CallSign, @Latitude, @Longitude, @Altitude, @Velocity, @Timestamp, @Heading)";
        await conn.ExecuteAsync(sql, data);
    }
}

public interface IFlightDataProvider
{
    string Name { get; }
    Task<FlightDataResult> GetDataAsync(CancellationToken ct);
}

public sealed record FlightDataResult(List<AircraftPosition>? Flights, string Provider, string? Reason = null, int? CreditsRemaining = null);

public sealed record CoveragePoint(string Name, double Lat, double Lon, int RadiusNm = 250);

public sealed class FlightDataOptions
{
    // Auto = coba OpenSky lalu adsb.fi. Nilai lain: OpenSky atau AdsbFi.
    public string Provider { get; set; } = "Auto";
    public int PollIntervalSeconds { get; set; } = 30;
    public List<CoveragePoint> CoveragePoints { get; set; } = new();

    public IReadOnlyList<CoveragePoint> ResolvePoints() => CoveragePoints.Count > 0 ? CoveragePoints : DefaultPoints;

    // Titik di sekitar hub Citilink; radius maksimum adsb.fi adalah 250 nm.
    public static readonly List<CoveragePoint> DefaultPoints = new()
    {
        new("CGK", -6.1256, 106.6558),
        new("SUB", -7.3798, 112.7869),
        new("KNO", 3.6422, 98.8853),
        new("UPG", -5.0616, 119.5540),
        new("BPN", -1.2683, 116.8945),
        new("DPS", -8.7482, 115.1672),
        new("BTH", 1.1210, 104.1180)
    };
}

public class OpenSkyService : IFlightDataProvider
{
    private readonly HttpClient _http;
    public OpenSkyService(HttpClient http)
    {
        _http = http;
    }

    public string Name => "OpenSky";

    // Bounding box Indonesia: satu request per polling, sudah hemat kredit.
    private const string Url = "https://opensky-network.org/api/states/all?lamin=-11.0&lomin=95.0&lamax=6.0&lomax=141.0";

    // Null Flights = pengambilan data gagal (rate limit / error), agar worker tidak
    // salah menganggap semua pesawat kehilangan sinyal.
    public async Task<FlightDataResult> GetDataAsync(CancellationToken ct)
    {
        try
        {
            using var res = await _http.GetAsync(Url, HttpCompletionOption.ResponseHeadersRead, ct);

            int? remaining = null;
            if (res.Headers.TryGetValues("X-Rate-Limit-Remaining", out var values)
                && int.TryParse(values.FirstOrDefault(), out var rem))
            {
                remaining = rem;
            }

            if (res.StatusCode == System.Net.HttpStatusCode.TooManyRequests)
                return new(null, Name, "429 rate limit", remaining);
            if (!res.IsSuccessStatusCode)
                return new(null, Name, $"HTTP {(int)res.StatusCode}", remaining);

            await using var stream = await res.Content.ReadAsStreamAsync(ct);
            var payload = await JsonSerializer.DeserializeAsync<OpenSkyResponse>(stream, new JsonSerializerOptions(JsonSerializerDefaults.Web), ct);

            if (payload?.states == null) return new(new List<AircraftPosition>(), Name, null, remaining);

            var flights = payload.states
                .Where(s => s is not null && s.Length > 10 && s[5] != null && s[6] != null)
                .Select(s =>
                {
                    double? GetDouble(object o)
                    {
                        if (o is JsonElement je && je.ValueKind == JsonValueKind.Number)
                            return je.GetDouble();
                        return null;
                    }

                    bool GetBool(object o) =>
                        o is JsonElement be && be.ValueKind == JsonValueKind.True;

                    return new AircraftPosition
                    {
                        Icao24 = s[0]?.ToString()?.Trim() ?? string.Empty,
                        CallSign = s[1]?.ToString()?.Trim() ?? string.Empty,
                        OriginCountry = s.Length > 2 ? s[2]?.ToString() : null,
                        Longitude = GetDouble(s[5]),
                        Latitude = GetDouble(s[6]),
                        Altitude = GetDouble(s[7]),
                        OnGround = s.Length > 8 && GetBool(s[8]),
                        Velocity = GetDouble(s[9]),
                        Heading = GetDouble(s[10]),
                        VerticalRate = s.Length > 11 ? GetDouble(s[11]) : null,
                        GeoAltitude = s.Length > 13 ? GetDouble(s[13]) : null,
                        Squawk = s.Length > 14 ? s[14]?.ToString()?.Trim() : null,
                        Timestamp = DateTime.UtcNow
                    };
                })
                .ToList();

            return new(flights, Name, null, remaining);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            return new(null, Name, ex.Message);
        }
    }
}

// adsb.fi: komunitas ADS-B, tanpa API key, batas 1 request/detik.
// Syarat: penggunaan non-komersial dan mencantumkan sumber adsb.fi.
public class AdsbFiService : IFlightDataProvider
{
    private const double FtToMeter = 0.3048;
    private const double KnotToMps = 0.514444;
    private const double FpmToMps = 0.00508;

    private readonly HttpClient _http;
    private readonly FlightDataOptions _options;

    public AdsbFiService(HttpClient http, FlightDataOptions options)
    {
        _http = http;
        _options = options;
    }

    public string Name => "adsb.fi";

    public async Task<FlightDataResult> GetDataAsync(CancellationToken ct)
    {
        var points = _options.ResolvePoints();
        var merged = new Dictionary<string, AircraftPosition>(StringComparer.OrdinalIgnoreCase);
        var okRequests = 0;
        string? lastError = null;

        for (var i = 0; i < points.Count; i++)
        {
            var point = points[i];
            var url = string.Create(System.Globalization.CultureInfo.InvariantCulture,
                $"api/v3/lat/{point.Lat}/lon/{point.Lon}/dist/{point.RadiusNm}");

            try
            {
                using var res = await _http.GetAsync(url, ct);
                if (!res.IsSuccessStatusCode)
                {
                    lastError = $"HTTP {(int)res.StatusCode} @{point.Name}";
                    continue;
                }

                await using var stream = await res.Content.ReadAsStreamAsync(ct);
                using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct);
                if (!doc.RootElement.TryGetProperty("ac", out var ac) || ac.ValueKind != JsonValueKind.Array)
                {
                    lastError = $"payload tanpa 'ac' @{point.Name}";
                    continue;
                }

                okRequests++;
                foreach (var item in ac.EnumerateArray())
                {
                    var flight = MapAircraft(item);
                    if (flight != null) merged[flight.Icao24] = flight;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                lastError = $"{ex.Message} @{point.Name}";
            }

            // Hormati batas 1 request/detik adsb.fi.
            if (i < points.Count - 1) await Task.Delay(1000, ct);
        }

        if (okRequests == 0) return new(null, Name, lastError ?? "tidak ada respons");
        return new(merged.Values.ToList(), Name, lastError);
    }

    private static AircraftPosition? MapAircraft(JsonElement item)
    {
        var hex = GetText(item, "hex");
        var lat = GetDouble(item, "lat");
        var lon = GetDouble(item, "lon");
        if (string.IsNullOrWhiteSpace(hex) || lat == null || lon == null) return null;

        var onGround = false;
        double? altFt = null;
        if (item.TryGetProperty("alt_baro", out var altBaro))
        {
            if (altBaro.ValueKind == JsonValueKind.Number) altFt = altBaro.GetDouble();
            else if (altBaro.ValueKind == JsonValueKind.String
                     && string.Equals(altBaro.GetString(), "ground", StringComparison.OrdinalIgnoreCase)) onGround = true;
        }

        var verticalFpm = GetDouble(item, "baro_rate") ?? GetDouble(item, "geom_rate");
        var track = GetDouble(item, "track") ?? GetDouble(item, "true_heading") ?? GetDouble(item, "mag_heading");

        return new AircraftPosition
        {
            Icao24 = hex.Trim().ToLowerInvariant(),
            CallSign = (GetText(item, "flight") ?? string.Empty).Trim(),
            Latitude = lat,
            Longitude = lon,
            Altitude = altFt * FtToMeter,
            GeoAltitude = GetDouble(item, "alt_geom") * FtToMeter,
            Velocity = GetDouble(item, "gs") * KnotToMps,
            VerticalRate = verticalFpm * FpmToMps,
            OnGround = onGround,
            Squawk = GetText(item, "squawk"),
            Heading = track,
            Timestamp = DateTime.UtcNow
        };
    }

    private static double? GetDouble(JsonElement e, string name)
    {
        if (!e.TryGetProperty(name, out var p)) return null;
        return p.ValueKind switch
        {
            JsonValueKind.Number => p.GetDouble(),
            JsonValueKind.String when double.TryParse(p.GetString(), System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out var v) => v,
            _ => null
        };
    }

    private static string? GetText(JsonElement e, string name)
    {
        if (!e.TryGetProperty(name, out var p)) return null;
        return p.ValueKind switch
        {
            JsonValueKind.String => p.GetString(),
            JsonValueKind.Number => p.GetRawText(),
            _ => null
        };
    }
}

// Memilih provider sesuai konfigurasi dan fallback otomatis saat OpenSky kena rate limit.
public sealed class FlightDataFeed
{
    private readonly OpenSkyService _openSky;
    private readonly AdsbFiService _adsbFi;
    private readonly FlightDataOptions _options;
    private readonly object _gate = new();

    private string _source = "none";
    private DateTime? _updatedAt;
    private int? _creditsRemaining;
    private string? _lastError;
    private string? _fallbackFrom;
    private int _aircraftCount;

    public FlightDataFeed(OpenSkyService openSky, AdsbFiService adsbFi, FlightDataOptions options)
    {
        _openSky = openSky;
        _adsbFi = adsbFi;
        _options = options;
    }

    public async Task<List<AircraftPosition>?> GetDataAsync(CancellationToken ct)
    {
        var mode = (_options.Provider ?? "Auto").Trim();

        if (mode.Equals("AdsbFi", StringComparison.OrdinalIgnoreCase))
            return Commit(await _adsbFi.GetDataAsync(ct), null);

        var primary = await _openSky.GetDataAsync(ct);
        if (primary.Flights != null)
        {
            if (primary.CreditsRemaining is int credits)
                Console.WriteLine($"[DATA] OpenSky sisa kredit: {credits}");
            return Commit(primary, null);
        }

        if (!mode.Equals("Auto", StringComparison.OrdinalIgnoreCase))
            return Commit(primary, null);

        Console.WriteLine($"[DATA] OpenSky gagal ({primary.Reason}); beralih ke adsb.fi.");
        var fallback = await _adsbFi.GetDataAsync(ct);
        return Commit(fallback, primary.Reason);
    }

    private List<AircraftPosition>? Commit(FlightDataResult result, string? fallbackFrom)
    {
        lock (_gate)
        {
            _source = result.Provider;
            _lastError = result.Reason;
            _fallbackFrom = fallbackFrom;
            if (result.Flights != null)
            {
                _updatedAt = DateTime.Now;
                _aircraftCount = result.Flights.Count;
                if (result.CreditsRemaining is int credits) _creditsRemaining = credits;
            }
        }

        Console.WriteLine($"[DATA] source={result.Provider} aircraft={result.Flights?.Count.ToString() ?? "none"} note={result.Reason ?? "-"}");
        return result.Flights;
    }

    public FlightDataStatus Status()
    {
        lock (_gate)
        {
            return new FlightDataStatus(_source, _updatedAt, _creditsRemaining, _lastError,
                _fallbackFrom, _aircraftCount, _options.PollIntervalSeconds);
        }
    }
}

public sealed record FlightDataStatus(string Source, DateTime? UpdatedAt, int? CreditsRemaining, string? LastError, string? FallbackFrom, int AircraftCount, int PollIntervalSeconds);

// Rute referensi per callsign dari adsbdb.com (gratis, tanpa API key).
// Data berbasis jadwal, bukan posisi aktual; cache 24 jam agar layanan tidak dibebani.
public sealed class RouteService
{
    private static readonly TimeSpan HitTtl = TimeSpan.FromHours(24);
    private static readonly TimeSpan MissTtl = TimeSpan.FromMinutes(30);

    private readonly HttpClient _http;
    private readonly IMemoryCache _cache;

    public RouteService(HttpClient http, IMemoryCache cache)
    {
        _http = http;
        _cache = cache;
    }

    public async Task<FlightRoute?> LookupAsync(string callsign, CancellationToken ct)
    {
        var cs = callsign.Trim().ToUpperInvariant();
        var key = $"route:{cs}";
        if (_cache.TryGetValue(key, out FlightRoute? cached)) return cached;

        FlightRoute? route = null;
        try
        {
            using var res = await _http.GetAsync($"v0/callsign/{Uri.EscapeDataString(cs)}", ct);
            if (res.IsSuccessStatusCode)
            {
                await using var stream = await res.Content.ReadAsStreamAsync(ct);
                using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct);

                if (doc.RootElement.TryGetProperty("response", out var response)
                    && response.ValueKind == JsonValueKind.Object
                    && response.TryGetProperty("flightroute", out var flightRoute))
                {
                    var origin = ReadAirport(flightRoute, "origin");
                    var destination = ReadAirport(flightRoute, "destination");
                    if (origin != null && destination != null)
                        route = new FlightRoute(cs, origin, destination);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[ROUTE] lookup {cs} gagal: {ex.Message}");
        }

        _cache.Set(key, route, route == null ? MissTtl : HitTtl);
        return route;
    }

    private static RouteAirport? ReadAirport(JsonElement flightRoute, string property)
    {
        if (!flightRoute.TryGetProperty(property, out var airport) || airport.ValueKind != JsonValueKind.Object)
            return null;

        string? Text(string name) =>
            airport.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

        var iata = Text("iata_code");
        var icao = Text("icao_code");
        if (string.IsNullOrWhiteSpace(iata) && string.IsNullOrWhiteSpace(icao)) return null;

        return new RouteAirport(iata ?? string.Empty, icao ?? string.Empty, Text("name") ?? string.Empty, Text("municipality") ?? string.Empty);
    }
}

public sealed record RouteAirport(string Iata, string Icao, string Name, string City);

public sealed record FlightRoute(string Callsign, RouteAirport Origin, RouteAirport Destination);


public class FlightWorker : BackgroundService
{
    private readonly FlightDataFeed _feed;
    private readonly FlightDataOptions _options;
    private readonly AircraftRepository _repo;
    private readonly IHubContext<FlightHub> _hub;
    private static readonly Dictionary<string, FlightState> _activeFlights = new();

    public FlightWorker(FlightDataFeed feed, FlightDataOptions options, AircraftRepository repo, IHubContext<FlightHub> hub)
    {
        _feed = feed;
        _options = options;
        _repo = repo;
        _hub = hub;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var data = await _feed.GetDataAsync(stoppingToken);
                if (data is null)
                {
                    // Data gagal diambil (429/error): jangan jalankan deteksi lost signal.
                    await Task.Delay(60000, stoppingToken);
                    continue;
                }

                var now = DateTime.UtcNow;

                // 1. Filter Citilink (CTV)
                var currentCtvFlights = data
                    .Where(x => !string.IsNullOrEmpty(x.Icao24)
                                && !string.IsNullOrEmpty(x.CallSign)
                                && x.CallSign.Trim().StartsWith("CTV"))
                    .ToList();

                foreach (var aircraft in currentCtvFlights)
                {
                    var icao = aircraft.Icao24;

                    if (!_activeFlights.TryGetValue(icao, out var state))
                    {
                        state = new FlightState { LastPosition = aircraft, LastSeen = now };
                        _activeFlights[icao] = state;
                    }

                    state.OnGroundSince = aircraft.OnGround ? state.OnGroundSince ?? now : null;
                    state.History.Add(new FlightSample
                    {
                        Time = now,
                        Lat = aircraft.Latitude ?? 0,
                        Lon = aircraft.Longitude ?? 0,
                        Altitude = aircraft.Altitude ?? 0,
                        OnGround = aircraft.OnGround
                    });
                    if (state.History.Count > 24) state.History.RemoveAt(0);

                    aircraft.Decision = DecisionEngine.Evaluate(aircraft, state, now);

                    var alertKey = aircraft.Decision.Level is "CRITICAL" or "WARNING" ? aircraft.Decision.Key : null;
                    if (alertKey != null && alertKey != state.LastDecisionKey)
                    {
                        var action = aircraft.Decision.Actions.FirstOrDefault() ?? "Review flight status.";
                        await SendAlert($"OCC_{aircraft.Decision.Level}", $"{aircraft.CallSign}: {aircraft.Decision.Headline}. {action}");
                    }
                    state.LastDecisionKey = alertKey;

                    state.LastPosition = aircraft;
                    state.LastSeen = now;
                }

                FlightFeed.Publish(currentCtvFlights);

                // --- ALERT: LOST SIGNAL (Communication Failure) ---
                // Cek pesawat yang ada di list tapi tidak muncul di data terbaru OpenSky selama > 5 menit
                var lostFlights = _activeFlights.Where(x => (now - x.Value.LastSeen).TotalMinutes > 5).ToList();
                foreach (var lost in lostFlights)
                {
                    await SendAlert("LOST_SIGNAL", $"No signal from {lost.Value.LastPosition.CallSign} for 5+ minutes!");
                    _activeFlights.Remove(lost.Key); // Hapus dari monitor
                }

                if (currentCtvFlights.Any())
                {
                    await _hub.Clients.All.SendAsync("flight_update", currentCtvFlights);
                }

                await Task.Delay(TimeSpan.FromSeconds(Math.Max(10, _options.PollIntervalSeconds)), stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Worker error: {ex.Message}");
                await Task.Delay(60000, stoppingToken);
            }
        }
    }

    private async Task SendAlert(string type, string message)
    {
        Console.WriteLine($"[ALERT {type}] {message}");
        // Kirim ke SignalR agar muncul di Dashboard OCC (Frontend)
        await _hub.Clients.All.SendAsync("occ_alert", new { Type = type, Message = message, Time = DateTime.Now });
    }

}

public static class DecisionEngine
{
    private const double FtPerMeter = 3.28084;
    private const double FpmPerMps = 196.85;
    private const double KtsPerMps = 1.94384;

    private sealed record Finding(int Score, string Key, string Headline, string Reason, string Action, string Impact);

    public static FlightDecision Evaluate(AircraftPosition f, FlightState state, DateTime now)
    {
        var findings = new List<Finding>();

        switch (f.Squawk)
        {
            case "7700":
                findings.Add(new(100, "SQUAWK_7700", "EMERGENCY — squawk 7700",
                    "Emergency squawk 7700 is active.",
                    "Establish priority handling with ATC and prepare diversion.",
                    "Safety-critical: prepare diversion, passenger care, and network recovery."));
                break;
            case "7600":
                findings.Add(new(95, "SQUAWK_7600", "RADIO FAILURE — squawk 7600",
                    "Radio-communication failure squawk 7600 is active.",
                    "Attempt backup communication and follow lost-comm procedures with ATC.",
                    "Safety-critical: ATC separation and crew coordination are degraded."));
                break;
            case "7500":
                findings.Add(new(100, "SQUAWK_7500", "UNLAWFUL INTERFERENCE — squawk 7500",
                    "Unlawful-interference squawk 7500 is active.",
                    "Follow hijack SOP, avoid unnecessary transmissions, and alert security authorities.",
                    "Security-critical: immediate escalation to duty manager and authorities."));
                break;
        }

        if (!f.OnGround && state.LastPosition.Altitude is double prevAlt && f.Altitude is double alt)
        {
            var dropFt = (prevAlt - alt) * FtPerMeter;
            if (dropFt > 2500)
            {
                findings.Add(new(90, "RAPID_DESCENT", "RAPID DESCENT",
                    $"Lost about {Math.Round(dropFt / 100) * 100:N0} ft since the previous update.",
                    "Confirm aircraft state with the crew; request priority handling and prepare diversion if the descent continues.",
                    "Safety-critical: possible diversion, emergency handling, and passenger compensation exposure."));
            }
        }

        if (f.VerticalRate is double vs && vs < -17)
        {
            findings.Add(new(60, "STEEP_DESCENT", "STEEP DESCENT PROFILE",
                $"Vertical speed {Math.Round(vs * FpmPerMps / 100) * 100:N0} ft/min.",
                "Verify the approach profile and altitude clearance with ATC.",
                "Monitor for unstable approach; no immediate cost impact."));
        }

        if (!f.OnGround && f.Altitude is > 1000 && f.Velocity is > 0 and < 55)
        {
            findings.Add(new(65, "LOW_SPEED", "LOW ENERGY STATE",
                $"Ground speed only {Math.Round(f.Velocity.Value * KtsPerMps)} kts at {Math.Round(f.Altitude.Value * FtPerMeter):N0} ft.",
                "Verify speed and flight state with the crew or ATC.",
                "Potential unstable approach or telemetry anomaly; monitor closely."));
        }

        if (!f.OnGround && f.Altitude is > 1500 && f.Velocity is > 80)
        {
            var pattern = DetectHolding(state);
            if (pattern is not null)
            {
                findings.Add(new(45, "HOLDING", "POSSIBLE HOLDING PATTERN",
                    $"Track confined within {pattern.Value.RadiusKm:F0} km for {pattern.Value.Minutes:F0} min.",
                    "Confirm holding clearance and fuel state; prepare an alternate if the hold is extended.",
                    "Additional fuel burn (~25 kg/min for an A320) and downstream delay risk."));
            }
        }

        if (f.OnGround && state.OnGroundSince is DateTime groundSince)
        {
            var groundMin = (now - groundSince).TotalMinutes;
            if (groundMin >= 240)
            {
                findings.Add(new(90, "GROUND_4H", "PROLONGED GROUND DELAY",
                    $"On ground for about {groundMin:F0} min since first observed.",
                    "Escalate to the OCC duty manager and prepare passenger compensation and rebooking.",
                    "PM 89 exposure ≈ Rp 54,000,000 (180 pax × Rp 300,000) plus recovery cost."));
            }
            else if (groundMin >= 60)
            {
                findings.Add(new(60, "GROUND_1H", "EXTENDED GROUND TIME",
                    $"On ground for about {groundMin:F0} min since first observed.",
                    "Coordinate turnaround, slot, and crew duty limits with ground ops.",
                    "Turnaround cost and slot risk are increasing."));
            }
            else if (groundMin >= 20)
            {
                findings.Add(new(35, "GROUND_20M", "EXTENDED GROUND OCCUPANCY",
                    $"On ground for about {groundMin:F0} min since first observed.",
                    "Check turnaround progress and slot compliance with ground ops.",
                    "Monitor the turnaround; PM 89 applies only beyond four hours."));
            }
        }

        if (findings.Count == 0)
        {
            return new FlightDecision
            {
                Level = "NORMAL",
                RiskScore = 0,
                Key = "NOMINAL",
                Headline = "Nominal operations",
                Reasons = { Describe(f) },
                Actions = { "Continue monitoring." },
                Impact = "No intervention required.",
                GeneratedAt = now
            };
        }

        findings = findings.OrderByDescending(x => x.Score).ToList();
        var top = findings[0];
        var risk = Math.Min(100, top.Score + (findings.Count - 1) * 5);

        return new FlightDecision
        {
            Level = risk >= 85 ? "CRITICAL" : risk >= 60 ? "WARNING" : "WATCH",
            RiskScore = risk,
            Key = top.Key,
            Headline = top.Headline,
            Reasons = findings.Select(x => x.Reason).Distinct().ToList(),
            Actions = findings.Select(x => x.Action).Distinct().Take(4).ToList(),
            Impact = top.Impact,
            GeneratedAt = now
        };
    }

    private static string Describe(AircraftPosition f)
    {
        if (f.OnGround) return "On ground; turnaround is being monitored.";

        var alt = f.Altitude is double a ? $"{Math.Round(a * FtPerMeter):N0} ft" : "unknown altitude";
        var speed = f.Velocity is double v ? $"{Math.Round(v * KtsPerMps)} kts" : "unknown speed";
        var phase = f.VerticalRate switch
        {
            > 0.5 => "Climbing",
            < -0.5 => "Descending",
            _ => "Cruising"
        };
        return $"{phase} at {alt}, {speed}.";
    }

    private static (double RadiusKm, double Minutes)? DetectHolding(FlightState state)
    {
        var samples = state.History.Where(x => !x.OnGround).ToList();
        if (samples.Count < 5) return null;

        var recent = samples.TakeLast(12).ToList();
        var minutes = (recent[^1].Time - recent[0].Time).TotalMinutes;
        if (minutes < 2) return null;

        var lat = recent.Average(x => x.Lat);
        var lon = recent.Average(x => x.Lon);
        var radiusKm = recent.Max(x => DistanceKm(lat, lon, x.Lat, x.Lon));
        return radiusKm <= 25 ? (radiusKm, minutes) : null;
    }

    private static double DistanceKm(double lat1, double lon1, double lat2, double lon2)
    {
        const double earthKm = 6371.0;
        var dLat = (lat2 - lat1) * Math.PI / 180;
        var dLon = (lon2 - lon1) * Math.PI / 180;
        var a = Math.Sin(dLat / 2) * Math.Sin(dLat / 2)
                + Math.Cos(lat1 * Math.PI / 180) * Math.Cos(lat2 * Math.PI / 180)
                * Math.Sin(dLon / 2) * Math.Sin(dLon / 2);
        return earthKm * 2 * Math.Atan2(Math.Sqrt(a), Math.Sqrt(1 - a));
    }
}