import { useState, useEffect, useCallback, useRef } from 'react';
import {
  HvTypography,
  HvButton,
  HvSwitch,
  HvLoading,
  HvTab,
  HvTabs,
  HvEmptyState,
  HvBanner,
  HvTag,
  HvDialog,
  HvDialogTitle,
  HvDialogContent,
  HvDialogActions,
} from '@hitachivantara/uikit-react-core';
import { Info } from '@hitachivantara/uikit-react-icons';
import { RequestInfo, OAuthProvider } from './types';
import { getActiveRequests, getHistoricalRequests, getAuthConfig, getAuthStatus, logout } from './api';
import RequestsTable from './RequestsTable';
import LoginPage from './LoginPage';

export default function App() {
  const [activeRequests, setActiveRequests] = useState<RequestInfo[]>([]);
  const [historicalRequests, setHistoricalRequests] = useState<RequestInfo[]>([]);

  const [activeLoading, setActiveLoading] = useState(false);
  const [historyLoading, setHistoryLoading] = useState(false);

  const [activeError, setActiveError] = useState<string | null>(null);
  const [historyError, setHistoryError] = useState<string | null>(null);

  const [isAdmin, setIsAdmin] = useState(false);
  const [userEmail, setUserEmail] = useState('');
  const [providers, setProviders] = useState<OAuthProvider[]>([]);
  const [showLoginPage, setShowLoginPage] = useState(true);

  const [activeTab, setActiveTab] = useState(0);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [showLogoutConfirm, setShowLogoutConfirm] = useState(false);

  const autoRefreshRef = useRef(autoRefresh);
  autoRefreshRef.current = autoRefresh;

  const loadActiveRequests = useCallback(async () => {
    setActiveLoading(true);
    setActiveError(null);
    try {
      const response = await getActiveRequests();
      if (response.success) {
        setActiveRequests(response.requests);
      } else {
        setActiveError('Failed to retrieve active requests');
        setActiveRequests([]);
      }
    } catch (err) {
      setActiveError(err instanceof Error ? err.message : 'An error occurred');
      setActiveRequests([]);
    } finally {
      setActiveLoading(false);
    }
  }, []);

  const loadHistoricalRequests = useCallback(async () => {
    setHistoryLoading(true);
    setHistoryError(null);
    try {
      const response = await getHistoricalRequests();
      if (response.success) {
        setHistoricalRequests(response.requests);
      } else {
        setHistoryError('Failed to retrieve historical requests');
        setHistoricalRequests([]);
      }
    } catch (err) {
      setHistoryError(err instanceof Error ? err.message : 'An error occurred');
      setHistoricalRequests([]);
    } finally {
      setHistoryLoading(false);
    }
  }, []);

  const loadAllData = useCallback(() => {
    loadActiveRequests();
    loadHistoricalRequests();
  }, [loadActiveRequests, loadHistoricalRequests]);

  // Load auth config and session status from backend
  useEffect(() => {
    getAuthConfig().then( config => {
      if ( config.oauthEnabled && config.providers.length > 0 ) {
        setProviders( config.providers );
        // Check if user already has an active session
        getAuthStatus()
          .then( status => {
            if ( status.authenticated ) {
              setUserEmail( status.email );
              setIsAdmin( status.admin );
              setShowLoginPage( false );
            }
          } )
          .catch( () => {
            // If auth status check fails, keep login page visible
            setShowLoginPage( true );
          } );
      } else {
        setShowLoginPage( false );
      }
    } );
  }, [] );

  const handleLogout = useCallback( async () => {
    setShowLogoutConfirm( false );
    await logout();
    setIsAdmin( false );
    setUserEmail( '' );
    setShowLoginPage( true );
  }, [] );

  useEffect(() => {
    loadAllData();
  }, [loadAllData]);

  useEffect(() => {
    const timer = setInterval(() => {
      if (autoRefreshRef.current) {
        loadAllData();
      }
    }, 30000);
    return () => clearInterval(timer);
  }, [loadAllData]);

  const isLoading = activeLoading || historyLoading;

  const renderTabContent = (
    loading: boolean,
    error: string | null,
    requests: RequestInfo[],
    emptyMessage: string,
    loadingMessage: string,
  ) => {
    if (loading) {
      return (
        <div className="hv-loading-wrapper">
          <HvLoading label={loadingMessage} />
        </div>
      );
    }

    if (error) {
      return (
        <HvBanner
          open
          variant="default"
          bannerContentProps={{ message: error }}
        />
      );
    }

    if (requests.length === 0) {
      return (
        <HvEmptyState
          icon={<Info />}
          message={emptyMessage}
        />
      );
    }

    return <RequestsTable requests={requests} isAdmin={isAdmin} />;
  };

  if ( showLoginPage && !userEmail && providers.length > 0 ) {
    return (
      <LoginPage
        providers={providers}
        onContinueAnonymous={() => setShowLoginPage( false )}
      />
    );
  }

  // Extracted header actions for clarity
  let headerActions: React.ReactNode = null;
  if (userEmail) {
    headerActions = <>
      <HvTypography variant="caption1">{userEmail}</HvTypography>
      {isAdmin && <HvTag label="admin" color="positive" type="semantic" />}
      <HvButton variant="secondaryGhost" onClick={() => setShowLogoutConfirm(true)}>Logout</HvButton>
    </>;
  } else if (providers.length > 0) {
    headerActions = <HvButton variant="primary" onClick={() => setShowLoginPage(true)}>Sign In</HvButton>;
  }

  return (
    <div className="hv-app-container">
      <div className="hv-header">
        <HvTypography variant="title1">
          🚀 Spark Requests Dashboard
        </HvTypography>
        <div style={{ marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: 12 }}>
          {headerActions}
        </div>
      </div>

      <div className="hv-toolbar">
        <HvTabs value={activeTab} onChange={(_e, val) => setActiveTab(val)}>
          <HvTab label={`Active Requests (${activeRequests.length})`} />
          <HvTab label={`History (${historicalRequests.length})`} />
        </HvTabs>

        <div className="hv-toolbar-actions">
          <HvSwitch
            checked={autoRefresh}
            onChange={(_e, checked) => setAutoRefresh(checked)}
            aria-label="Auto-refresh"
          />
          <HvTypography variant="caption1" style={{ marginRight: 16 }}>
            Auto-refresh (30s)
          </HvTypography>
          <HvButton
            variant="primary"
            onClick={loadAllData}
            disabled={isLoading}
          >
            {isLoading ? 'Loading...' : 'Refresh'}
          </HvButton>
        </div>
      </div>

      <div className="hv-content-panel">
        {activeTab === 0 && (
          <>
            <HvTypography variant="title3" style={{ marginBottom: 16 }}>
              Active Requests
            </HvTypography>
            {renderTabContent(
              activeLoading,
              activeError,
              activeRequests,
              'No active requests at the moment.',
              'Loading active requests...',
            )}
          </>
        )}

        {activeTab === 1 && (
          <>
            <HvTypography variant="title3" style={{ marginBottom: 16 }}>
              Historical Requests
            </HvTypography>
            {renderTabContent(
              historyLoading,
              historyError,
              historicalRequests,
              'No historical requests available.',
              'Loading historical requests...',
            )}
          </>
        )}
      </div>

      <HvDialog open={showLogoutConfirm} onClose={() => setShowLogoutConfirm( false )}>
        <HvDialogTitle className="hv-logout-dialog-title">
          Confirm Logout
        </HvDialogTitle>
        <HvDialogContent className="hv-logout-dialog-content">
          <HvTypography>
            Are you sure you want to log out?
          </HvTypography>
        </HvDialogContent>
        <HvDialogActions className="hv-logout-dialog-actions">
          <HvButton
            variant="secondaryGhost"
            onClick={() => setShowLogoutConfirm( false )}
            className="logout-btn-cancel"
          >
            Cancel
          </HvButton>
          <HvButton
            variant="primary"
            onClick={handleLogout}
            className="logout-btn-confirm"
          >
            Logout
          </HvButton>
        </HvDialogActions>
      </HvDialog>
    </div>
  );
}
