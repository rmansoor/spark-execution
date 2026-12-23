# Spark Requests Dashboard

A React application that displays active and historical Spark requests from the Spark daemon API.

## Features

- **Active Requests Tab**: View all currently running Spark requests
- **History Tab**: View all completed/historical Spark requests
- **Auto-refresh**: Automatically refresh data every 30 seconds (toggleable)
- **Manual Refresh**: Manually refresh data at any time
- **Table View**: See App ID, Job Name, Start/Completed Time, Status, and Messages

## Prerequisites

- Node.js (v18 or higher)
- npm (v9 or higher)

## Installation

1. Navigate to the project directory:
   ```
   cd spark-execution-ui
   ```

2. Install dependencies:
   ```
   npm install
   ```

## Running the Application

### Development Server

```
npm run dev
```

Open the URL shown in the terminal (default `http://localhost:5173/`).

**Note**: During development, for API calls to work, you'll need to either:
- Run the backend on the same origin, or
- Use a browser extension to bypass CORS, or  
- Configure your backend to allow CORS from the Vite dev server origin

### Production

In production, the built UI is served from the same server as the backend (port 53000), so API calls use relative paths (e.g., `/api/v1/requests/active`) and work automatically.

### API Endpoints

The application uses the following API endpoints:
- `GET /api/v1/requests/active` - Active Spark requests
- `GET /api/v1/requests/history` - Historical Spark requests


## Project Structure

```
spark-execution-ui/
├── src/                      # Source code
│   ├── types.ts              # TypeScript interfaces
│   ├── api.ts                # API fetch functions
│   ├── App.tsx               # Main App component
│   ├── RequestsTable.tsx     # Reusable table component
│   ├── main.tsx              # React entry point
│   ├── styles.css            # Global styles
│   └── vite-env.d.ts         # Vite type declarations
├── tests/                    # Test files (separate from src)
│   ├── setup.ts              # Test environment setup
│   ├── mockData.ts           # Mock data for tests
│   ├── api.test.ts           # API tests
│   ├── App.test.tsx          # App component tests
│   └── RequestsTable.test.tsx # Table component tests
├── index.html                # HTML entry point
├── package.json              # Dependencies
├── tsconfig.json             # TypeScript configuration
├── vite.config.ts            # Vite configuration
└── vitest.config.ts          # Test configuration
```

## Testing

The project includes a comprehensive test suite with 45+ tests.

### Running Tests

```bash
# Run all tests
npm test

# Run tests in watch mode
npm run test:watch

# Run tests with UI
npm run test:ui

# Run tests with coverage
npm run test:coverage
```

### Test Structure

All test files are organized in the `tests/` directory, separate from source code:
- **setup.ts**: Global test configuration
- **mockData.ts**: Reusable mock data
- **\*.test.ts(x)**: Test files for corresponding components

See [tests/README.md](tests/README.md) for more details on the test structure.

## Build

```
npm run build
```

Output is in the `dist/` directory.
