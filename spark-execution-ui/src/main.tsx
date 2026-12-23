import React from 'react';
import ReactDOM from 'react-dom/client';
import { HvProvider } from '@hitachivantara/uikit-react-core';
import App from './App';
import './styles.css';

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <HvProvider>
      <App />
    </HvProvider>
  </React.StrictMode>
);
