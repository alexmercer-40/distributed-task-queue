import { Routes, Route } from 'react-router-dom'
import Layout from './components/Layout'
import Dashboard from './pages/Dashboard'
import Jobs from './pages/Jobs'
import JobDetail from './pages/JobDetail'
import SubmitJob from './pages/SubmitJob'
import Workflows from './pages/Workflows'
import CronJobs from './pages/CronJobs'
import Batches from './pages/Batches'

export default function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route path="/" element={<Dashboard />} />
        <Route path="/jobs" element={<Jobs />} />
        <Route path="/jobs/:id" element={<JobDetail />} />
        <Route path="/submit" element={<SubmitJob />} />
        <Route path="/workflows" element={<Workflows />} />
        <Route path="/cron" element={<CronJobs />} />
        <Route path="/batches" element={<Batches />} />
      </Route>
    </Routes>
  )
}
