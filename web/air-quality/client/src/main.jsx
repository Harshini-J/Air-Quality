import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';

import AirQualityApp from './airquality/AirQualityApp.jsx';
import './styles.css';

createRoot(document.getElementById('root')).render(
  <StrictMode>
    <AirQualityApp />
  </StrictMode>,
);