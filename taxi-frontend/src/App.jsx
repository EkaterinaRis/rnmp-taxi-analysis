import { useEffect, useState } from 'react'
import './App.css'

function money(value) {
  return `$${Number(value || 0).toLocaleString(undefined, { maximumFractionDigits: 2 })}`
}

function time(value) {
  return value ? new Date(value).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) : '--'
}

function Metric({ label, value, accent }) {
  return (
    <div className="metric">
      <span>{label}</span>
      <strong className={accent || ''}>{value}</strong>
    </div>
  )
}

function App() {
  const [data, setData] = useState({ revenue: [], trends: [], routes: [], airport: [], alerts: [] })
  const [updated, setUpdated] = useState(null)
  const [online, setOnline] = useState(false)
  const [apiStatus, setApiStatus] = useState(null)
  const [requestError, setRequestError] = useState(null)
  const [statusError, setStatusError] = useState(null)

  useEffect(() => {
    const load = async () => {
      try {
        const response = await fetch('/api/dashboard')
        if (!response.ok) throw new Error(`/api/dashboard returned HTTP ${response.status}`)
        setData(await response.json())
        setOnline(true)
        setUpdated(new Date())
        setRequestError(null)
      } catch (error) {
        setOnline(false)
        setRequestError(error instanceof Error ? error.message : String(error))
      }

      try {
        const response = await fetch('/api/status')
        if (!response.ok) throw new Error(`/api/status returned HTTP ${response.status}`)
        setApiStatus(await response.json())
        setStatusError(null)
      } catch (error) {
        setApiStatus(null)
        setStatusError(error instanceof Error ? error.message : String(error))
      }
    }
    load()
    const timer = setInterval(load, 3000)
    return () => clearInterval(timer)
  }, [])

  const revenue = data.revenue || []
  const trends = data.trends || []
  const routes = data.routes || []
  const airport = data.airport || []
  const alerts = data.alerts || []
  const totalAmount = revenue.reduce((sum, item) => sum + Number(item.totalAmount || 0), 0)
  const rides = revenue.reduce((sum, item) => sum + Number(item.rides || 0), 0)
  const totalTips = revenue.reduce((sum, item) => sum + Number(item.totalTips || 0), 0)
  const topLocations = [...revenue].sort((a, b) => b.totalAmount - a.totalAmount).slice(0, 6)
  const maxRevenue = Math.max(...topLocations.map((item) => item.totalAmount || 0), 1)
  const eventCount = Object.values(apiStatus?.counts || {}).reduce((sum, count) => sum + Number(count || 0), 0)
  const statusLabel = !online
    ? 'Connecting'
    : statusError
      ? 'Status unavailable'
      : apiStatus?.error
        ? 'Kafka disconnected'
        : eventCount === 0
          ? 'Connected · waiting for data'
          : 'Live stream'
  const statusMessage = requestError
    || statusError
    || apiStatus?.error
    || (!apiStatus?.kafka_connected && online
      ? 'Kafka consumer is disconnected'
      : updated
        ? `Updated ${updated.toLocaleTimeString()}`
        : 'Waiting for data')

  return (
    <main>
      <header>
        <div>
          <p className="eyebrow">RNMP / LIVE OPERATIONS</p>
          <h1>Taxi Analytics</h1>
        </div>
        <div className="status">
          <span className={online ? 'dot live' : 'dot'} />
          <span>{statusLabel}</span>
          <small>{statusMessage}</small>
        </div>
      </header>

      <section className="metrics">
        <Metric label="Total revenue" value={money(totalAmount)} accent="yellow" />
        <Metric label="Recorded rides" value={rides.toLocaleString()} />
        <Metric label="Total tips" value={money(totalTips)} />
        <Metric label="Active alerts" value={alerts.length} accent={alerts.length ? 'red' : ''} />
      </section>

      <section className="grid">
        <article className="card revenue-card">
          <div className="card-head">
            <div><p>Revenue</p><h2>Top pickup locations</h2></div>
            <span className="tag">5 min</span>
          </div>
          <div className="bars">
            {topLocations.map((item) => (
              <div className="bar-row" key={`${item.locationId}-${item.windowStart}-${item.windowEnd}`}>
                <span>#{item.locationId}</span>
                <div className="bar-track"><div className="bar" style={{ width: `${(item.totalAmount / maxRevenue) * 100}%` }} /></div>
                <strong>{money(item.totalAmount)}</strong>
              </div>
            ))}
            {!topLocations.length && <p className="empty">Waiting for revenue windows</p>}
          </div>
        </article>

        <article className="card">
          <div className="card-head">
            <div><p>Traffic</p><h2>Recent trends</h2></div>
            <span className="tag">20 min</span>
          </div>
          <div className="table-wrap">
            <table>
              <thead><tr><th>Location</th><th>Rides</th><th>Revenue</th><th>Window</th></tr></thead>
              <tbody>
                {trends.slice(0, 7).map((item, index) => (
                  <tr key={`${item.locationId}-${item.windowStart}-${index}`}>
                    <td>#{item.locationId}</td><td>{item.rides}</td><td>{money(item.revenue)}</td><td>{time(item.windowEnd)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            {!trends.length && <p className="empty">Waiting for traffic data</p>}
          </div>
        </article>

        <article className="card">
          <div className="card-head">
            <div><p>Routes</p><h2>Popular routes</h2></div>
            <span className="tag">10 min</span>
          </div>
          <div className="route-list">
            {routes.slice(0, 6).map((item, index) => (
              <div className="route" key={`${item.pickupLocation}-${item.dropoffLocation}-${index}`}>
                <b>{index + 1}</b>
                <div><strong>#{item.pickupLocation} <span>→</span> #{item.dropoffLocation}</strong><small>{item.rides} rides · {Number(item.averageDistance || 0).toFixed(1)} mi</small></div>
                <strong>{money(item.totalRevenue)}</strong>
              </div>
            ))}
            {!routes.length && <p className="empty">Waiting for route data</p>}
          </div>
        </article>

        <article className="card">
          <div className="card-head">
            <div><p>Airports</p><h2>Airport activity</h2></div>
            <span className="tag">10 min</span>
          </div>
          <div className="airport-list">
            {airport.slice(0, 6).map((item, index) => {
              const toAirport = item.direction === 'AIRPORT_DROPOFF'
              return (
              <div className="airport" key={`${item.airportId}-${item.direction}-${index}`}>
                <span>Airport #{item.airportId}</span>
                <b className={toAirport ? 'inbound' : 'outbound'}>{toAirport ? 'To airport' : 'From airport'}</b>
                <strong>{item.rides} rides</strong>
              </div>
              )
            })}
            {!airport.length && <p className="empty">Waiting for airport data</p>}
          </div>
        </article>

        <article className="card alerts-card">
          <div className="card-head">
            <div><p>Detections</p><h2>Live alerts</h2></div>
            <span className="tag red-tag">{alerts.length} active</span>
          </div>
          <div className="alert-list">
            {alerts.slice(0, 8).map((item, index) => (
              <div className="alert" key={`${item.alert}-${item.timestamp || item.locationId}-${index}`}>
                <span className="alert-icon">!</span>
                <div>
                  <strong>{item.alert?.replaceAll('_', ' ')}</strong>
                  <small>{item.locationId ? `Location #${item.locationId}` : `Locations #${item.pickupLocation} → #${item.dropoffLocation}`}</small>
                </div>
                <b>{item.fare ? money(item.fare) : item.rideCount ? `${item.rideCount} rides` : 'Detected'}</b>
              </div>
            ))}
            {!alerts.length && <p className="empty">No active alerts</p>}
          </div>
        </article>
      </section>
    </main>
  )
}

export default App
