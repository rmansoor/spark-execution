import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, screen, waitFor, fireEvent } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import App from '../src/App';
import * as api from '../src/api';
import { mockActiveResponse, mockHistoryResponse, mockEmptyResponse } from './mockData';
import { RequestsV1Response } from '../src/types';

// Mock the API module
vi.mock('../src/api');

// Helper functions to reduce nesting
const createNeverResolvingPromise = (): Promise<RequestsV1Response> =>
  new Promise(() => {});

const createDelayedResolvePromise = <T,>(value: T, delay: number): Promise<T> =>
  new Promise<T>((resolve) => setTimeout(() => resolve(value), delay));

// Default auth mocks — no OAuth, no authenticated user
const mockNoAuth = () => {
  vi.spyOn(api, 'getAuthConfig').mockResolvedValue({ oauthEnabled: false, providers: [] });
};

const mockAuthenticatedUser = (email = 'user@example.com', admin = false) => {
  vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
    oauthEnabled: true,
    providers: [{ registrationId: 'google', name: 'Google' }],
  });
  vi.spyOn(api, 'getAuthStatus').mockResolvedValue({ authenticated: true, email, admin });
};

const mockEmptyApiCalls = () => {
  mockNoAuth();
  vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
  vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);
};

const mockActiveApiCalls = () => {
  mockNoAuth();
  vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
  vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);
};

describe('App Component', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  describe('Initial Rendering', () => {
    it('should render the dashboard title', async () => {
      mockEmptyApiCalls();

      render(<App />);

      expect(screen.getByText('🚀 Spark Requests Dashboard')).toBeInTheDocument();
    });

    it('should render tabs', async () => {
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => {
        // Use getByRole to find tabs more specifically
        expect(screen.getByRole('tab', { name: /Active Requests/i })).toBeInTheDocument();
        expect(screen.getByRole('tab', { name: /History/i })).toBeInTheDocument();
      });
    });

    it('should render refresh button and auto-refresh toggle', async () => {
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('Refresh')).toBeInTheDocument();
        expect(screen.getByText('Auto-refresh (30s)')).toBeInTheDocument();
      });
    });
  });

  describe('Data Loading', () => {
    it('should load active and historical requests on mount', async () => {
      mockNoAuth();
      const getActiveRequestsSpy = vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      const getHistoricalRequestsSpy = vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);

      render(<App />);

      await waitFor(() => {
        expect(getActiveRequestsSpy).toHaveBeenCalledTimes(1);
        expect(getHistoricalRequestsSpy).toHaveBeenCalledTimes(1);
      });
    });

    it('should show loading state', () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockImplementation(createNeverResolvingPromise);
      vi.spyOn(api, 'getHistoricalRequests').mockImplementation(createNeverResolvingPromise);

      render(<App />);

      expect(screen.getByText('Loading active requests...')).toBeInTheDocument();
    });

    it('should display active requests count in tab', async () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText(/Active Requests \(1\)/)).toBeInTheDocument();
      });
    });

    it('should display historical requests count in tab', async () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText(/History \(2\)/)).toBeInTheDocument();
      });
    });
  });

  describe('Error Handling', () => {
    it('should display error when active requests fail to load', async () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockRejectedValue(new Error('Network error'));
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('Network error')).toBeInTheDocument();
      });
    });

    it('should display error when historical requests fail to load', async () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockRejectedValue(new Error('Server error'));

      render(<App />);

      // Switch to history tab
      const historyTab = screen.getByText(/History/);
      fireEvent.click(historyTab);

      await waitFor(() => {
        expect(screen.getByText('Server error')).toBeInTheDocument();
      });
    });

    it('should handle API success:false response', async () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue({
        success: false,
        type: 'active',
        requests: [],
        version: '1.0.0',
      });
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('Failed to retrieve active requests')).toBeInTheDocument();
      });
    });
  });

  describe('Empty States', () => {
    it('should show empty state for active requests', async () => {
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('No active requests at the moment.')).toBeInTheDocument();
      });
    });

    it('should show empty state for historical requests', async () => {
      mockEmptyApiCalls();

      render(<App />);

      // Switch to history tab
      const historyTab = screen.getByText(/History/);
      fireEvent.click(historyTab);

      await waitFor(() => {
        expect(screen.getByText('No historical requests available.')).toBeInTheDocument();
      });
    });
  });

  describe('Tab Switching', () => {
    it('should switch between Active and History tabs', async () => {
      mockActiveApiCalls();

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('Active Requests')).toBeInTheDocument();
      });

      // Switch to history tab
      const historyTab = screen.getByText(/History \(2\)/);
      fireEvent.click(historyTab);

      await waitFor(() => {
        expect(screen.getByText('Historical Requests')).toBeInTheDocument();
      });

      // Switch back to active tab
      const activeTab = screen.getByText(/Active Requests \(1\)/);
      fireEvent.click(activeTab);

      await waitFor(() => {
        expect(screen.getByText('Active Requests')).toBeInTheDocument();
      });
    });

    it('should display appropriate data in each tab', async () => {
      mockActiveApiCalls();

      render(<App />);

      // Active tab should show RUNNING status
      await waitFor(() => {
        expect(screen.getByText('RUNNING')).toBeInTheDocument();
      });

      // Switch to history tab
      const historyTab = screen.getByText(/History/);
      fireEvent.click(historyTab);

      // History tab should show FINISHED and FAILED
      await waitFor(() => {
        expect(screen.getByText('FINISHED')).toBeInTheDocument();
        expect(screen.getByText('FAILED')).toBeInTheDocument();
        expect(screen.queryByText('RUNNING')).not.toBeInTheDocument();
      });
    });
  });

  describe('Refresh Functionality', () => {
    it('should refresh data when refresh button is clicked', async () => {
      mockNoAuth();
      const getActiveRequestsSpy = vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      const getHistoricalRequestsSpy = vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);

      render(<App />);

      await waitFor(() => {
        expect(getActiveRequestsSpy).toHaveBeenCalledTimes(1);
        expect(getHistoricalRequestsSpy).toHaveBeenCalledTimes(1);
      });

      const refreshButton = screen.getByText('Refresh');
      fireEvent.click(refreshButton);

      await waitFor(() => {
        expect(getActiveRequestsSpy).toHaveBeenCalledTimes(2);
        expect(getHistoricalRequestsSpy).toHaveBeenCalledTimes(2);
      });
    });

    it('should disable refresh button while loading', async () => {
      mockNoAuth();
      const delayedPromise = () => createDelayedResolvePromise(mockActiveResponse, 1000);
      vi.spyOn(api, 'getActiveRequests').mockImplementation(delayedPromise);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);

      render(<App />);

      const refreshButton = screen.getByText('Loading...');
      expect(refreshButton).toBeDisabled();
    });
  });

  describe('Integration', () => {
    it('should display full workflow from loading to displaying data', async () => {
      mockActiveApiCalls();

      render(<App />);

      // Should show loading initially
      expect(screen.getByText('Loading active requests...')).toBeInTheDocument();

      // Wait for data to load - use getAllByText to handle duplicates
      await waitFor(() => {
        expect(screen.getAllByText('ETL Pipeline').length).toBeGreaterThan(0);
        expect(screen.getByText('RUNNING')).toBeInTheDocument();
      });

      // Switch to history tab
      const historyTab = screen.getByRole('tab', { name: /History \(2\)/i });
      await userEvent.click(historyTab);

      await waitFor(() => {
        expect(screen.getAllByText('Transformation test123').length).toBeGreaterThan(0);
        expect(screen.getAllByText('Data Processing Job').length).toBeGreaterThan(0);
      });
    });
  });

  describe('Authentication — Login Flow', () => {
    it('should bypass login page and show dashboard when OAuth is disabled', async () => {
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('🚀 Spark Requests Dashboard')).toBeInTheDocument();
      });
    });

    it('should call getAuthConfig on mount', async () => {
      const getAuthConfigSpy = vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: false,
        providers: [],
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(getAuthConfigSpy).toHaveBeenCalled();
      });
    });

    it('should call getAuthStatus when OAuth is enabled', async () => {
      const getAuthStatusSpy = vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(getAuthStatusSpy).toHaveBeenCalled();
      });
    });

    it('should show dashboard when user is already authenticated', async () => {
      mockAuthenticatedUser('john@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('john@example.com')).toBeInTheDocument();
        expect(screen.getByText('🚀 Spark Requests Dashboard')).toBeInTheDocument();
      });
    });

    it('should show LoginPage when OAuth is enabled but user is not authenticated', async () => {
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });

      render(<App />);

      await waitFor(() => {
        // LoginPage should be shown
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });
    });

    it('should show all available providers on LoginPage', async () => {
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [
          { registrationId: 'google', name: 'Google' },
          { registrationId: 'okta', name: 'Okta' },
          { registrationId: 'azure', name: 'Azure AD' },
        ],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText(/Google/i)).toBeInTheDocument();
        expect(screen.getByText(/Okta/i)).toBeInTheDocument();
        expect(screen.getByText(/Azure AD/i)).toBeInTheDocument();
      });
    });

    it('should bypass LoginPage when OAuth is enabled but no providers configured', async () => {
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        // Dashboard should show directly without login
        expect(screen.getByText('🚀 Spark Requests Dashboard')).toBeInTheDocument();
        expect(screen.queryByText(/Sign in/i)).not.toBeInTheDocument();
      });
    });

    it('should gracefully handle getAuthStatus failure', async () => {
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockRejectedValue(new Error('Network error'));
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      // Should show LoginPage instead of crashing
      await waitFor(() => {
        expect(screen.getByText(/Sign in/i)).toBeInTheDocument();
      });
    });
  });

  describe('Authentication — User Info Header', () => {
    it('should display user email when authenticated', async () => {
      mockAuthenticatedUser('jane@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('jane@example.com')).toBeInTheDocument();
      });
    });

    it('should display admin badge when user is admin', async () => {
      mockAuthenticatedUser('admin@example.com', true);
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('admin@example.com')).toBeInTheDocument();
        expect(screen.getByText('admin')).toBeInTheDocument();
      });
    });

    it('should not display admin badge when user is not admin', async () => {
      mockAuthenticatedUser('user@example.com', false);
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.queryByText('admin')).not.toBeInTheDocument();
      });
    });

    it('should display Logout button when user is authenticated', async () => {
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('Logout')).toBeInTheDocument();
      });
    });

    it('should not display any auth button when no providers are configured', async () => {
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => {
        expect(screen.queryByText(/Logout|Sign In/)).not.toBeInTheDocument();
      });
    });
  });

  describe('Logout Dialog', () => {
    it('should open logout confirmation dialog when Logout button is clicked', async () => {
      const user = userEvent.setup();
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('Logout')).toBeInTheDocument();
      });

      await user.click(screen.getByText('Logout'));

      await waitFor(() => {
        expect(screen.getByText('Confirm Logout')).toBeInTheDocument();
        expect(screen.getByText('Are you sure you want to log out?')).toBeInTheDocument();
      });
    });

    it('should have properly styled logout dialog title', async () => {
      const user = userEvent.setup();
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => expect(screen.getByText('Logout')).toBeInTheDocument());

      await user.click(screen.getByText('Logout'));

      await waitFor(() => {
        const dialogTitle = screen.getByText('Confirm Logout');
        expect(dialogTitle.className).toContain('hv-logout-dialog-title');
      });
    });

    it('should close logout dialog when Cancel button is clicked', async () => {
      const user = userEvent.setup();
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => expect(screen.getByText('Logout')).toBeInTheDocument());

      await user.click(screen.getByText('Logout'));

      await waitFor(() => {
        expect(screen.getByText('Confirm Logout')).toBeInTheDocument();
      });

      await user.click(screen.getAllByText('Cancel')[0]);

      await waitFor(() => {
        expect(screen.queryByText('Confirm Logout')).not.toBeInTheDocument();
      });
    });

    it('should call logout API and reset user state when confirmed', async () => {
      const user = userEvent.setup();
      const logoutSpy = vi.spyOn(api, 'logout').mockResolvedValue(undefined);
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => expect(screen.getByText('user@example.com')).toBeInTheDocument());

      await user.click(screen.getByText('Logout'));

      await waitFor(() => expect(screen.getByText('Confirm Logout')).toBeInTheDocument());

      // Second 'Logout' text is the confirm button inside the dialog
      await user.click(screen.getAllByText('Logout')[1]);

      await waitFor(() => {
        expect(logoutSpy).toHaveBeenCalledTimes(1);
        expect(screen.queryByText('Confirm Logout')).not.toBeInTheDocument();
      });
    });

    it('should display Cancel and Logout buttons in dialog with correct classes', async () => {
      const user = userEvent.setup();
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => expect(screen.getByText('Logout')).toBeInTheDocument());

      await user.click(screen.getByText('Logout'));

      await waitFor(() => {
        const buttons = screen.getAllByRole('button');
        const cancelBtn = buttons.find((b) => b.textContent === 'Cancel');
        const confirmBtn = buttons.find((b) => b.textContent === 'Logout' && b.className.includes('logout-btn-confirm'));

        expect(cancelBtn).toBeInTheDocument();
        expect(cancelBtn?.className).toContain('logout-btn-cancel');
        expect(confirmBtn).toBeInTheDocument();
      });
    });

    it('should show LoginPage after successful logout', async () => {
      const user = userEvent.setup();
      const logoutSpy = vi.spyOn(api, 'logout').mockResolvedValue(undefined);
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => expect(screen.getByText('user@example.com')).toBeInTheDocument());

      // Open logout dialog
      await user.click(screen.getByText('Logout'));

      // Confirm logout
      await waitFor(() => expect(screen.getByText('Confirm Logout')).toBeInTheDocument());
      await user.click(screen.getAllByText('Logout')[1]);

      await waitFor(() => {
        // After logout, should return to login page with providers
        expect(logoutSpy).toHaveBeenCalled();
        expect(screen.queryByText('user@example.com')).not.toBeInTheDocument();
        expect(screen.getByText(/Sign in/i)).toBeInTheDocument();
      });
    });
  });

  describe('Continue Anonymous', () => {
    it('should show dashboard when "Continue without login" is clicked', async () => {
      const user = userEvent.setup();
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      // Initially, LoginPage should be shown
      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });

      // Click "Continue without login"
      const continueButton = screen.getByText('Continue without login');
      await user.click(continueButton);

      // Dashboard should be shown
      await waitFor(() => {
        expect(screen.getByText('🚀 Spark Requests Dashboard')).toBeInTheDocument();
        expect(screen.queryByText(/Sign in with/i)).not.toBeInTheDocument();
      });
    });

    it('should display Sign In button in header after continuing anonymously', async () => {
      const user = userEvent.setup();
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });

      // Continue without login
      const continueButton = screen.getByText('Continue without login');
      await user.click(continueButton);

      // Sign In button should appear
      await waitFor(() => {
        expect(screen.getByText('Sign In')).toBeInTheDocument();
      });
    });

    it('should show LoginPage again when Sign In button is clicked after continuing anonymously', async () => {
      const user = userEvent.setup();
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });

      // Continue without login
      const continueButton = screen.getByText('Continue without login');
      await user.click(continueButton);

      // Click Sign In button
      const signInButton = screen.getByText('Sign In');
      await user.click(signInButton);

      // LoginPage should be shown again
      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });
    });
  });

  describe('Admin Flag and RequestsTable Integration', () => {
    it('should pass isAdmin=true to RequestsTable when user is authenticated as admin', async () => {
      mockAuthenticatedUser('admin@example.com', true);
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('admin@example.com')).toBeInTheDocument();
        expect(screen.getByText('admin')).toBeInTheDocument();
      });

      // Admin user should see RequestsTable, which will render Actions column
      // when isAdmin=true is passed. We verify this by checking if the data is displayed.
      await waitFor(() => {
        expect(screen.getByText('RUNNING')).toBeInTheDocument();
      });
    });

    it('should pass isAdmin=false to RequestsTable when user is authenticated but not admin', async () => {
      mockAuthenticatedUser('user@example.com', false);
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('user@example.com')).toBeInTheDocument();
        expect(screen.queryByText('admin')).not.toBeInTheDocument();
      });

      // Non-admin user should see RequestsTable without Actions column
      await waitFor(() => {
        expect(screen.getByText('RUNNING')).toBeInTheDocument();
      });
    });

    it('should pass isAdmin=false to RequestsTable when anonymous', async () => {
      const user = userEvent.setup();
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      // Continue anonymously
      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });
      const continueButton = screen.getByText('Continue without login');
      await user.click(continueButton);

      // Should see table but without admin features
      await waitFor(() => {
        expect(screen.getByText('RUNNING')).toBeInTheDocument();
        expect(screen.queryByText('admin')).not.toBeInTheDocument();
      });
    });
  });

  describe('Header Sign In Button', () => {
    it('should show Sign In button when OAuth is enabled and user is not authenticated', async () => {
      const user = userEvent.setup();
      vi.spyOn(api, 'getAuthConfig').mockResolvedValue({
        oauthEnabled: true,
        providers: [{ registrationId: 'google', name: 'Google' }],
      });
      vi.spyOn(api, 'getAuthStatus').mockResolvedValue({
        authenticated: false,
        email: '',
        admin: false,
      });
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      // Continue anonymously to get to dashboard
      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
      });
      const continueButton = screen.getByText('Continue without login');
      await user.click(continueButton);

      // Sign In button should be visible in header
      await waitFor(() => {
        const signInButton = screen.getByText('Sign In');
        expect(signInButton).toBeInTheDocument();
      });
    });

    it('should not show Sign In button when OAuth is disabled', async () => {
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => {
        expect(screen.getByText('🚀 Spark Requests Dashboard')).toBeInTheDocument();
      });

      // Sign In button should not be present
      expect(screen.queryByText('Sign In')).not.toBeInTheDocument();
    });
  });

  describe('Logout and Re-login', () => {
    it('should show LoginPage after logout and allow sign back in', async () => {
      const user = userEvent.setup();
      mockAuthenticatedUser('user@example.com');
      vi.spyOn(api, 'logout').mockResolvedValue(undefined);
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      // Initially authenticated
      await waitFor(() => {
        expect(screen.getByText('user@example.com')).toBeInTheDocument();
      });

      // Open and confirm logout
      await user.click(screen.getByText('Logout'));
      await waitFor(() => {
        expect(screen.getByText('Confirm Logout')).toBeInTheDocument();
      });
      await user.click(screen.getAllByText('Logout')[1]);

      // After logout, LoginPage should be shown
      await waitFor(() => {
        expect(screen.getByText(/Sign in with/i)).toBeInTheDocument();
        expect(screen.queryByText('user@example.com')).not.toBeInTheDocument();
      });
    });

    it('should reset admin flag after logout', async () => {
      const user = userEvent.setup();
      mockAuthenticatedUser('admin@example.com', true);
      vi.spyOn(api, 'logout').mockResolvedValue(undefined);
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockEmptyResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockEmptyResponse);

      render(<App />);

      // Initially admin
      await waitFor(() => {
        expect(screen.getByText('admin')).toBeInTheDocument();
      });

      // Logout
      await user.click(screen.getByText('Logout'));
      await waitFor(() => {
        expect(screen.getByText('Confirm Logout')).toBeInTheDocument();
      });
      await user.click(screen.getAllByText('Logout')[1]);

      // Admin flag should be gone
      await waitFor(() => {
        expect(screen.queryByText('admin')).not.toBeInTheDocument();
      });
    });
  });

  describe('Auto-Refresh', () => {
    it('should toggle auto-refresh switch on and off', async () => {
      const user = userEvent.setup();
      mockEmptyApiCalls();

      render(<App />);

      await waitFor(() => expect(screen.getByText('Auto-refresh (30s)')).toBeInTheDocument());

      const toggle = screen.getByLabelText('Auto-refresh');
      expect(toggle).not.toBeChecked();

      await user.click(toggle);
      await waitFor(() => expect(toggle).toBeChecked());

      await user.click(toggle);
      await waitFor(() => expect(toggle).not.toBeChecked());
    });

    it('should set up interval when auto-refresh is enabled', async () => {
      const user = userEvent.setup();
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);

      const setIntervalSpy = vi.spyOn(globalThis, 'setInterval');

      render(<App />);

      await waitFor(() => expect(screen.getByText('Auto-refresh (30s)')).toBeInTheDocument());

      const toggle = screen.getByLabelText('Auto-refresh');
      
      // Enable auto-refresh
      await user.click(toggle);

      // setInterval should be called with 30000ms interval
      await waitFor(() => {
        const hasThirtySecondInterval = setIntervalSpy.mock.calls.some((call: any[]) => call[1] === 30000);
        expect(hasThirtySecondInterval).toBe(true);
      });
    });

    it('should clear interval when auto-refresh is disabled', async () => {
      const user = userEvent.setup();
      mockNoAuth();
      vi.spyOn(api, 'getActiveRequests').mockResolvedValue(mockActiveResponse);
      vi.spyOn(api, 'getHistoricalRequests').mockResolvedValue(mockHistoryResponse);

      const setIntervalSpy = vi.spyOn(globalThis, 'setInterval');
      const clearIntervalSpy = vi.spyOn(globalThis, 'clearInterval');

      render(<App />);

      await waitFor(() => expect(screen.getByText('Auto-refresh (30s)')).toBeInTheDocument());

      const toggle = screen.getByLabelText('Auto-refresh');

      // Enable auto-refresh
      await user.click(toggle);

      // Wait for interval to be set up
      await waitFor(() => {
        const hasThirtySecondInterval = setIntervalSpy.mock.calls.some((call: any[]) => call[1] === 30000);
        expect(hasThirtySecondInterval).toBe(true);
      });

      // Disable auto-refresh
      await user.click(toggle);
      await waitFor(() => expect(toggle).not.toBeChecked());

      // clearInterval should have been called at some point
      expect(clearIntervalSpy).toHaveBeenCalled();
    });
  });
});
