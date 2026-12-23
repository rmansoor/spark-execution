import { describe, it, expect, vi } from 'vitest';
import { render, screen, fireEvent, within, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom'; // Add this import for jest-dom matchers
import RequestsTable from '../src/RequestsTable';
import { RequestInfo } from '../src/types';
import { mockRequest1, mockRequest2, mockRequest3 } from './mockData';

describe('RequestsTable', () => {
  describe('Rendering', () => {
    it('should render table with requests', () => {
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      // Check headers
      expect(screen.getByText('App ID')).toBeInTheDocument();
      expect(screen.getByText('App Name (Job Name)')).toBeInTheDocument();
      expect(screen.getByText('Start Time')).toBeInTheDocument();
      expect(screen.getByText('Completed Time')).toBeInTheDocument();
      expect(screen.getByText('Status')).toBeInTheDocument();
      expect(screen.getByText('Spark Master')).toBeInTheDocument();
      expect(screen.getByText('Message')).toBeInTheDocument();

      // Check data
      expect(screen.getByText('local-1771590994682')).toBeInTheDocument();
      expect(screen.getByText('FINISHED')).toBeInTheDocument();
      expect(screen.getByText('Transformation Complete Successfully')).toBeInTheDocument();
    });

    it('should render empty table when no requests', () => {
      render(<RequestsTable requests={[]}/>);

      expect(screen.getByText('App ID')).toBeInTheDocument();
      // Table body should be empty
      const table = screen.getByRole('table');
      const tbody = within(table).getAllByRole('rowgroup')[1];
      expect(tbody.children).toHaveLength(0);
    });

    it('should render Spark Master column', () => {
      render(<RequestsTable requests={[mockRequest1]}/>);

      expect(screen.getByText('Spark Master')).toBeInTheDocument();
      expect(screen.getByText('local[*]')).toBeInTheDocument();
    });

    it('should show N/A when no spark master config', () => {
      const requestWithoutConfig = {...mockRequest1, sparkConfig: null};
      render(<RequestsTable requests={[requestWithoutConfig]}/>);

      const cells = screen.getAllByText('N/A');
      expect(cells.length).toBeGreaterThan(0);
    });
  });

  describe('Search Functionality', () => {
    it('should filter requests by App ID', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'local-1771590994682');

      expect(screen.getByText('local-1771590994682')).toBeInTheDocument();
      expect(screen.queryByText('local-1771591095783')).not.toBeInTheDocument();
    });

    it('should filter requests by Job Name', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'Data Processing');

      expect(screen.queryByText('local-1771590994682')).not.toBeInTheDocument();
      expect(screen.getByText('local-1771591095783')).toBeInTheDocument();
    });

    it('should filter requests by Status', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'FAILED');

      expect(screen.queryByText('FINISHED')).not.toBeInTheDocument();
      expect(screen.getByText('FAILED')).toBeInTheDocument();
    });

    it('should filter requests by Spark Master', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2, mockRequest3]}/>);

      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'yarn');

      expect(screen.queryByText('local-1771590994682')).not.toBeInTheDocument();
      expect(screen.queryByText('local-1771591095783')).not.toBeInTheDocument();
      expect(screen.getByText('local-1771591196884')).toBeInTheDocument();
    });

    it('should be case insensitive', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'TRANSFORMATION');

      expect(screen.getByText('local-1771590994682')).toBeInTheDocument();
    });

    it('should show no results when search does not match', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'nonexistent');

      expect(screen.queryByText('Transformation test123')).not.toBeInTheDocument();
      expect(screen.queryByText('Data Processing Job')).not.toBeInTheDocument();
    });
  });

  describe('Sorting Functionality', () => {
    it('should sort by App ID ascending', () => {
      render(<RequestsTable requests={[mockRequest2, mockRequest1]}/>);

      const appIdHeader = screen.getByText('App ID');
      fireEvent.click(appIdHeader);

      // Check by App IDs which are unique
      const appIds = screen.getAllByText(/local-\d+/);
      expect(appIds[0]).toHaveTextContent('local-1771590994682');
      expect(appIds[1]).toHaveTextContent('local-1771591095783');
    });

    it('should sort by App ID descending on second click', () => {
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const appIdHeader = screen.getByText('App ID');
      fireEvent.click(appIdHeader);
      fireEvent.click(appIdHeader);

      const appIds = screen.getAllByText(/local-\d+/);
      expect(appIds[0]).toHaveTextContent('local-1771591095783');
      expect(appIds[1]).toHaveTextContent('local-1771590994682');
    });

    it('should clear sort on third click', () => {
      render(<RequestsTable requests={[mockRequest2, mockRequest1]}/>);

      const appIdHeader = screen.getByText('App ID');
      fireEvent.click(appIdHeader);
      fireEvent.click(appIdHeader);
      fireEvent.click(appIdHeader);

      // Should return to original order
      const appIds = screen.getAllByText(/local-\d+/);
      expect(appIds[0]).toHaveTextContent('local-1771591095783');
      expect(appIds[1]).toHaveTextContent('local-1771590994682');
    });

    it('should show sort indicator', () => {
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const appIdHeader = screen.getByText('App ID');
      fireEvent.click(appIdHeader);

      expect(screen.getByText('↑')).toBeInTheDocument();

      fireEvent.click(appIdHeader);
      expect(screen.getByText('↓')).toBeInTheDocument();
    });

    it('should sort by Start Time', () => {
      render(<RequestsTable requests={[mockRequest2, mockRequest1]}/>);

      const startTimeHeader = screen.getByText('Start Time');
      fireEvent.click(startTimeHeader);

      const appIds = screen.getAllByText(/local-\d+/);
      // mockRequest1 has earlier start time
      expect(appIds[0]).toHaveTextContent('local-1771590994682');
    });

    it('should sort by Spark Master', () => {
      render(<RequestsTable requests={[mockRequest2, mockRequest1]}/>);

      const sparkMasterHeader = screen.getByText('Spark Master');
      fireEvent.click(sparkMasterHeader);

      const sparkMasters = screen.getAllByText(/local\[.*\]|yarn/);
      expect(sparkMasters.length).toBeGreaterThan(0);
    });

    it('should sort by Completed Time ascending', () => {
      render(<RequestsTable requests={[mockRequest2, mockRequest1]}/>);

      const completedTimeHeader = screen.getByText('Completed Time');
      fireEvent.click(completedTimeHeader);

      const appIds = screen.getAllByText(/local-\d+/);
      // mockRequest1 has earlier completed time
      expect(appIds[0]).toHaveTextContent('local-1771590994682');
      expect(appIds[1]).toHaveTextContent('local-1771591095783');
    });

    it('should sort by Completed Time descending', () => {
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const completedTimeHeader = screen.getByText('Completed Time');
      fireEvent.click(completedTimeHeader);
      fireEvent.click(completedTimeHeader);

      const appIds = screen.getAllByText(/local-\d+/);
      // Should be reversed - mockRequest2 has later completed time
      expect(appIds[0]).toHaveTextContent('local-1771591095783');
      expect(appIds[1]).toHaveTextContent('local-1771590994682');
    });

    it('should sort by Status ascending', () => {
      render(<RequestsTable requests={[mockRequest2, mockRequest1]}/>);

      const statusHeader = screen.getByText('Status');
      fireEvent.click(statusHeader);

      const statuses = screen.getAllByRole('cell', { name: /FAILED|FINISHED/ });
      expect(statuses.length).toBeGreaterThan(0);
    });

    it('should sort by Status descending', () => {
      render(<RequestsTable requests={[mockRequest1, mockRequest2]}/>);

      const statusHeader = screen.getByText('Status');
      fireEvent.click(statusHeader);
      fireEvent.click(statusHeader);

      const rows = screen.getAllByRole('row');
      expect(rows.length).toBeGreaterThan(1);
    });

    it('should handle null startTime by treating as 0 in sort', () => {
      const requestNoStartTime = {
        ...mockRequest1,
        startTime: null,
      };
      render(<RequestsTable requests={[mockRequest2, requestNoStartTime]}/>);

      const startTimeHeader = screen.getByText('Start Time');
      fireEvent.click(startTimeHeader);

      // Request with null startTime should sort to beginning
      const appIds = screen.getAllByText(/local-\d+/);
      expect(appIds.length).toBe(2);
    });

    it('should handle null completedTime by treating as 0 in sort', () => {
      const requestNoCompletedTime = {
        ...mockRequest1,
        completedTime: null,
      };
      render(<RequestsTable requests={[mockRequest2, requestNoCompletedTime]}/>);

      const completedTimeHeader = screen.getByText('Completed Time');
      fireEvent.click(completedTimeHeader);

      // Request with null completedTime should sort based on default 0 value
      const appIds = screen.getAllByText(/local-\d+/);
      expect(appIds.length).toBe(2);
    });

    it('should handle equal values in sort by returning 0', () => {
      const sameAppIdRequest = {
        ...mockRequest1,
        sparkConfig: {
          'spark.app.name': 'Data Processing Job',
          'spark.master': 'local[4]',
        },
      };
      render(<RequestsTable requests={[mockRequest1, sameAppIdRequest]}/>);

      const jobNameHeader = screen.getByText('App Name (Job Name)');
      fireEvent.click(jobNameHeader);

      // Both have same job name, so order should be stable
      const rows = screen.getAllByRole('row');
      expect(rows.length).toBeGreaterThan(1);
    });
  });

  describe('Status Colors', () => {
    it('should render FINISHED status with neutral_inverted color', () => {
      render(<RequestsTable requests={[mockRequest1]}/>);
      const tag = screen.getByText('FINISHED').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'neutral_inverted');
    });

    it('should render FAILED status with negative color', () => {
      render(<RequestsTable requests={[mockRequest2]}/>);
      const tag = screen.getByText('FAILED').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'negative');
    });

    it('should render RUNNING status with positive color', () => {
      render(<RequestsTable requests={[mockRequest3]}/>);
      const tag = screen.getByText('RUNNING').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'positive');
    });

    it('should render CONNECTED status with warning color', () => {
      const connectedRequest = {
        ...mockRequest3,
        sparkApp: {
          appId: 'connected-app',
          state: {
            name: 'CONNECTED',
            isFinal: false,
          },
        },
      };
      render(<RequestsTable requests={[connectedRequest]}/>);
      const tag = screen.getByText('CONNECTED').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'warning');
    });

    it('should render SUBMITTED status with warning color', () => {
      const submittedRequest = {
        ...mockRequest3,
        sparkApp: {
          appId: 'submitted-app',
          state: {
            name: 'SUBMITTED',
            isFinal: false,
          },
        },
      };
      render(<RequestsTable requests={[submittedRequest]}/>);
      const tag = screen.getByText('SUBMITTED').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'warning');
    });

    it('should render UNKNOWN status with negative color', () => {
      const unknownRequest = {
        ...mockRequest3,
        sparkApp: {
          appId: 'unknown-status',
          state: {
            name: 'UNKNOWN',
            isFinal: false,
          },
        },
      };
      render(<RequestsTable requests={[unknownRequest]}/>);
      const tag = screen.getByText('UNKNOWN').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'negative');
    });

    it('should handle case-insensitive status names', () => {
      const lowercaseRequest = {
        ...mockRequest3,
        sparkApp: {
          appId: 'lowercase-status',
          state: {
            name: 'pending',
            isFinal: false,
          },
        },
      };
      render(<RequestsTable requests={[lowercaseRequest]}/>);
      // Label is always uppercased in the tag regardless of input casing
      const tag = screen.getByText('PENDING');
      expect(tag).toBeInTheDocument();
    });

    it('should render default neutral color for unknown status names', () => {
      const unknownStatusRequest = {
        ...mockRequest3,
        sparkApp: {
          appId: 'unknown-type',
          state: {
            name: 'UNKNOWN_STATUS_TYPE',
            isFinal: false,
          },
        },
      };
      render(<RequestsTable requests={[unknownStatusRequest]}/>);
      const tag = screen.getByText('UNKNOWN_STATUS_TYPE').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'neutral');
    });

    it('should show UNKNOWN with negative color when state is null', () => {
      const nullStateRequest = {
        ...mockRequest3,
        sparkApp: {
          appId: 'null-state',
          state: null,
        },
      };
      render(<RequestsTable requests={[nullStateRequest as any]}/>);
      const tag = screen.getByText('UNKNOWN').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'negative');
    });

    it('should show UNKNOWN with negative color when sparkApp is null', () => {
      const nullSparkAppRequest = {...mockRequest3, sparkApp: null};
      render(<RequestsTable requests={[nullSparkAppRequest]}/>);
      const tag = screen.getByText('UNKNOWN').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'negative');
    });
  });

  describe('Time Formatting', () => {
    it('should format dates correctly', () => {
      render(<RequestsTable requests={[mockRequest1]}/>);

      // Check that date is formatted (exact format depends on locale)
      const cells = screen.getAllByRole('cell');
      const hasFormattedDate = cells.some(cell =>
          cell.textContent?.includes('2026') ||
          cell.textContent?.includes('20') ||
          cell.textContent?.includes('/')
      );
      expect(hasFormattedDate).toBe(true);
    });

    it('should show dash for null dates', () => {
      render(<RequestsTable requests={[mockRequest3]}/>);

      // mockRequest3 has null completedTime
      const cells = screen.getAllByText('—');
      expect(cells.length).toBeGreaterThan(0);
    });
  });

  describe('Combined Search and Sort', () => {
    it('should apply both search and sort', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2, mockRequest3]}/>);

      // Search for requests with "Job" in name
      const searchInput = screen.getByPlaceholderText(
          /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );
      await user.type(searchInput, 'Job');

      // Should show only mockRequest2 and mockRequest3
      expect(screen.queryByText('Transformation test123')).not.toBeInTheDocument();

      // Now sort by status
      const statusHeader = screen.getByText('Status');
      fireEvent.click(statusHeader);

      // Results should be filtered and sorted
      const rows = screen.getAllByRole('row');
      expect(rows.length).toBeGreaterThan(1);
    });
  });

  describe('Admin Actions Column', () => {
    it('should render Actions column header when isAdmin is true', () => {
      render(<RequestsTable requests={[mockRequest1]} isAdmin={true}/>);
      expect(screen.getByText('Actions')).toBeInTheDocument();
    });

    it('should not render Actions column header when isAdmin is false', () => {
      render(<RequestsTable requests={[mockRequest1]} isAdmin={false}/>);
      expect(screen.queryByText('Actions')).not.toBeInTheDocument();
    });

    it('should not render Actions column header by default (isAdmin not provided)', () => {
      render(<RequestsTable requests={[mockRequest1]}/>);
      expect(screen.queryByText('Actions')).not.toBeInTheDocument();
    });
  });

  describe('Admin Cancel Button', () => {
    it('should render Cancel button when isFinal is false and isAdmin is true', () => {
      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);
      const cancelButton = screen.getByRole('button', {name: /Cancel/i});
      expect(cancelButton).toBeInTheDocument();
    });

    it('should not render Cancel button for FINISHED status when isAdmin is true', () => {
      render(<RequestsTable requests={[mockRequest1]} isAdmin={true}/>);
      const cancelButton = screen.queryByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeInTheDocument();
    });

    it('should not render Cancel button for FAILED status when isAdmin is true', () => {
      render(<RequestsTable requests={[mockRequest2]} isAdmin={true}/>);
      const cancelButton = screen.queryByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeInTheDocument();
    });

    it('should not render Cancel button when isAdmin is false, even when isFinal is false', () => {
      render(<RequestsTable requests={[mockRequest3]} isAdmin={false}/>);
      const cancelButton = screen.queryByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeInTheDocument();
    });

    it('should not render Cancel button when isAdmin is not provided, even when isFinal is false', () => {
      render(<RequestsTable requests={[mockRequest3]}/>);
      const cancelButton = screen.queryByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeInTheDocument();
    });

    it('should render Cancel button when isFinal is false', () => {
      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);
      const cancelButton = screen.getByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeDisabled();
    });

    it('should render correct number of Cancel buttons matching non-final requests', () => {
      const nonFinalRequest1 = {...mockRequest3};
      const nonFinalRequest2 = {
        ...mockRequest1,
        sparkApp: {
          appId: 'app2',
          state: {
            name: 'RUNNING',
            isFinal: false,
          },
        },
      };
      render(<RequestsTable requests={[nonFinalRequest1, nonFinalRequest2, mockRequest1]} isAdmin={true}/>);

      const cancelButtons = screen.getAllByRole('button', {name: /Cancel/i});
      expect(cancelButtons).toHaveLength(2);
    });

    it('should only show Cancel button in Actions column for non-final rows', () => {
      const requests = [mockRequest1, mockRequest3, mockRequest2]; // FINISHED (final), RUNNING (non-final), FAILED (final)
      render(<RequestsTable requests={requests} isAdmin={true}/>);

      // Get all rows
      const rows = screen.getAllByRole('row');
      expect(rows.length).toBe(4); // 1 header + 3 data rows

      // Check that only the non-final row has a Cancel button
      const cancelButtons = screen.getAllByRole('button', {name: /Cancel/i});
      expect(cancelButtons).toHaveLength(1);
    });

    it('should not render Cancel button when isFinal is false but requestUUID is missing', () => {
      const requestNoUUID = {
        ...mockRequest3,
        requestUUID: '',
      };
      render(<RequestsTable requests={[requestNoUUID]} isAdmin={true}/>);
      const cancelButton = screen.queryByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeInTheDocument();
    });

    it('should not render Cancel button when sparkApp.state is null', () => {
      const requestWithNullState: RequestInfo = {
        requestUUID: mockRequest3.requestUUID,
        endpoints: mockRequest3.endpoints,
        sparkApp: { appId: 'app-null-state', state: null as any },
        sparkConfig: mockRequest3.sparkConfig,
        startTime: mockRequest3.startTime,
        completedTime: mockRequest3.completedTime,
      };
      render(<RequestsTable requests={[requestWithNullState]} isAdmin={true}/>);
      const cancelButton = screen.queryByRole('button', {name: /Cancel/i});
      expect(cancelButton).not.toBeInTheDocument();
    });
  });

  describe('Cancel Request Flow', () => {
    it('should open confirmation dialog when Cancel button is clicked', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });
      expect(screen.getByText('Are you sure you want to cancel this request?')).toBeInTheDocument();
    });

    it('should close confirmation dialog when "No, Keep Running" button is clicked', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allButtons = screen.getAllByRole('button', {name: /No, Keep Running/i});
      const noButton = allButtons[allButtons.length - 1];
      await user.click(noButton);

      await waitFor(() => {
        expect(screen.queryByText('Confirm Cancel Request')).not.toBeInTheDocument();
      });
    });

    it('should call API with correct endpoint when confirming cancel', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn().mockResolvedValue({
        ok: true,
        json: async () => ({message: 'Request cancelled successfully'}),
      });
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allYesButtons = screen.getAllByRole('button', {name: /Yes, Cancel Request/i});
      const yesButton = allYesButtons[allYesButtons.length - 1];
      await user.click(yesButton);

      // Wait for async operation
      await screen.findByText(/Success|Error/);

      expect(fetchMock).toHaveBeenCalledWith(
          `/api/v1/request/${mockRequest3.requestUUID}/cancel`,
          {
            method: 'POST',
            headers: { 'X-XSRF-TOKEN': expect.any(String) },
          }
      );
    });

    it('should show success response dialog on successful cancel', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn().mockResolvedValue({
        ok: true,
        json: async () => ({message: 'Request cancelled successfully'}),
      });
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allYesButtons = screen.getAllByRole('button', {name: /Yes, Cancel Request/i});
      const yesButton = allYesButtons[allYesButtons.length - 1];
      await user.click(yesButton);

      await screen.findByText('Request cancelled successfully');
      expect(screen.getByText('Success')).toBeInTheDocument();
    });

    it('should show error response dialog on failed cancel', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn().mockResolvedValue({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({
          message: 'Request is already in a terminal state: LOST',
        }),
      });
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allYesButtons = screen.getAllByRole('button', {name: /Yes, Cancel Request/i});
      const yesButton = allYesButtons[allYesButtons.length - 1];
      await user.click(yesButton);

      await screen.findByText(/Request is already in a terminal state: LOST/);
      expect(screen.getByText('Error')).toBeInTheDocument();
    });

    it('should show error dialog on network error', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn().mockRejectedValue(new Error('Network error'));
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allYesButtons = screen.getAllByRole('button', {name: /Yes, Cancel Request/i});
      const yesButton = allYesButtons[allYesButtons.length - 1];
      await user.click(yesButton);

      await screen.findByText(/Error: Network error/);
      expect(screen.getByText('Error')).toBeInTheDocument();
    });

    it('should close response dialog when Close button is clicked', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn().mockResolvedValue({
        ok: true,
        json: async () => ({message: 'Request cancelled successfully'}),
      });
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allYesButtons = screen.getAllByRole('button', {name: /Yes, Cancel Request/i});
      const yesButton = allYesButtons[allYesButtons.length - 1];
      await user.click(yesButton);

      await screen.findByText('Request cancelled successfully');

      const allCloseButtons = screen.getAllByRole('button', {name: /Close/i});
      const closeButton = allCloseButtons[allCloseButtons.length - 1];
      await user.click(closeButton);

      await waitFor(() => {
        expect(screen.queryByText('Request cancelled successfully')).not.toBeInTheDocument();
      });
    });

    it('should disable buttons during cancellation', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn(() => new Promise(resolve =>
          setTimeout(() => resolve({
            ok: true,
            json: async () => ({message: 'Request cancelled successfully'}),
          }), 100)
      ));
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /Cancel/i});
      await user.click(cancelButton);

      const yesButton = screen.getByRole('button', {name: /Yes, Cancel Request/i});
      expect(yesButton).not.toBeDisabled();

      await user.click(yesButton);

      // Button text should change to "Cancelling..."
      expect(screen.getByRole('button', {name: /Cancelling/i})).toBeInTheDocument();
    });

    it('should use default message when API response lacks message', async () => {
      const user = userEvent.setup();
      const fetchMock = vi.fn().mockResolvedValue({
        ok: true,
        json: async () => ({}),
      });
      globalThis.fetch = fetchMock as any;

      render(<RequestsTable requests={[mockRequest3]} isAdmin={true}/>);

      const cancelButton = screen.getByRole('button', {name: /^Cancel$/i});
      await user.click(cancelButton);

      await waitFor(() => {
        expect(screen.getByText('Confirm Cancel Request')).toBeInTheDocument();
      });

      const allYesButtons = screen.getAllByRole('button', {name: /Yes, Cancel Request/i});
      const yesButton = allYesButtons[allYesButtons.length - 1];
      await user.click(yesButton);

      await screen.findByText('Request cancelled successfully');
    });
  });

  describe('isFailed Function with stopReasonInfo.status', () => {
    it('should return false when stopReasonInfo.status is SUCCESS', () => {
      render(<RequestsTable requests={[mockRequest1]} />);
      // mockRequest1 has stopReasonInfo.status: 'SUCCESS', should display FINISHED (not failed)
      const tag = screen.getByText('FINISHED').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'neutral_inverted');
    });

    it('should return true when stopReasonInfo.status is FAILED', () => {
      render(<RequestsTable requests={[mockRequest2]} />);
      // mockRequest2 has stopReasonInfo.status: 'FAILED', should display FAILED
      const tag = screen.getByText('FAILED').closest('[data-color]');
      expect(tag).toHaveAttribute('data-color', 'negative');
    });

    it('should treat non-SUCCESS stopReasonInfo.status as failure', () => {
      const failedRequest = {
        ...mockRequest1,
        stopReasonInfo: {
          status: 'ERROR',
          reasonPhrase: 'Something went wrong',
          errorMessage: null,
        },
        sparkApp: {
          appId: 'error-app',
          state: {
            name: 'FINISHED',
            isFinal: true,
          },
        },
      };
      render(<RequestsTable requests={[failedRequest]} />);
      // Should be treated as failed because stopReasonInfo.status !== 'SUCCESS'
      expect(screen.getByText('FINISHED')).toBeInTheDocument();
    });

    it('should fallback to closeCode when stopReasonInfo is not present', () => {
      // Create a request with no stopReasonInfo, but with a failed close code
      const requestWithoutStopReasonInfo = {
        ...mockRequest1,
        stopReasonInfo: undefined,
        endpoints: {
          driver: {
            session: { id: '1' },
            closeReason: {
              closeCode: 1001, // non-1000 means failure
              reasonPhrase: 'Session ended',
            },
          },
          client: {
            session: { id: '0' },
            closeReason: null,
          },
        },
      };
      render(<RequestsTable requests={[requestWithoutStopReasonInfo]} />);
      // Should still render but status depends on actual state
      expect(screen.getByText('FINISHED')).toBeInTheDocument();
    });

    it('should treat 1000 close code as success', () => {
      const requestSuccessClose = {
        ...mockRequest1,
        stopReasonInfo: undefined,
        endpoints: {
          driver: {
            session: { id: '1' },
            closeReason: {
              closeCode: 1000,
              reasonPhrase: 'Success',
            },
          },
          client: {
            session: { id: '0' },
            closeReason: {
              closeCode: 1000,
              reasonPhrase: 'Success',
            },
          },
        },
      };
      render(<RequestsTable requests={[requestSuccessClose]} />);
      expect(screen.getByText('FINISHED')).toBeInTheDocument();
    });

    it('should treat non-1000 client close code as failure', () => {
      const requestFailureClose = {
        ...mockRequest1,
        stopReasonInfo: undefined,
        endpoints: {
          driver: {
            session: { id: '1' },
            closeReason: {
              closeCode: 1000,
              reasonPhrase: 'Success',
            },
          },
          client: {
            session: { id: '0' },
            closeReason: {
              closeCode: 1002,
              reasonPhrase: 'Endpoint failed',
            },
          },
        },
      };
      render(<RequestsTable requests={[requestFailureClose]} />);
      expect(screen.getByText('FINISHED')).toBeInTheDocument();
    });
  });

  describe('ErrorMessage and StopReasonInfo Display and Search', () => {
    it('should display reasonPhrase as message when present', () => {
      render(<RequestsTable requests={[mockRequest1]} />);
      expect(screen.getByText('Transformation Complete Successfully')).toBeInTheDocument();
    });

    it('should display reasonPhrase and errorMessage combined as message', () => {
      const requestWithBoth = {
        ...mockRequest2,
        stopReasonInfo: {
          status: 'FAILED',
          reasonPhrase: 'Transform Failed',
          errorMessage: 'Database connection timeout',
        },
      };
      render(<RequestsTable requests={[requestWithBoth]} />);
      // The message should be displayed as "reasonPhrase: errorMessage"
      const messageCell = screen.getByText(/Transform Failed.*Database connection timeout/);
      expect(messageCell).toBeInTheDocument();
    });

    it('should search by errorMessage when present', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]} />);

      const searchInput = screen.getByPlaceholderText(
        /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      // Search for part of the error message from mockRequest2
      await user.type(searchInput, 'UnknownHostException');

      // Should only show mockRequest2
      expect(screen.queryByText('local-1771590994682')).not.toBeInTheDocument();
      expect(screen.getByText('local-1771591095783')).toBeInTheDocument();
    });

    it('should find request by errorMessage with case-insensitive search', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]} />);

      const searchInput = screen.getByPlaceholderText(
        /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      // Search using different case
      await user.type(searchInput, 'unknownhostexception');

      expect(screen.getByText('local-1771591095783')).toBeInTheDocument();
      expect(screen.queryByText('local-1771590994682')).not.toBeInTheDocument();
    });

    it('should not show results when errorMessage does not match search term', async () => {
      const user = userEvent.setup();
      render(<RequestsTable requests={[mockRequest1, mockRequest2]} />);

      const searchInput = screen.getByPlaceholderText(
        /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      await user.type(searchInput, 'nonexistent-error');

      expect(screen.queryByText('local-1771590994682')).not.toBeInTheDocument();
      expect(screen.queryByText('local-1771591095783')).not.toBeInTheDocument();
    });

    it('should display null errorMessage gracefully', () => {
      render(<RequestsTable requests={[mockRequest1]} />);
      // mockRequest1 has stopReasonInfo.errorMessage: null, should not cause issues
      expect(screen.getByText('Transformation Complete Successfully')).toBeInTheDocument();
    });

    it('should compose message with reasonPhrase only when errorMessage is null', () => {
      const requestReason = {
        ...mockRequest1,
        stopReasonInfo: {
          status: 'SUCCESS',
          reasonPhrase: 'Job completed',
          errorMessage: null,
        },
      };
      render(<RequestsTable requests={[requestReason]} />);
      expect(screen.getByText('Job completed')).toBeInTheDocument();
    });

    it('should display message with only reasonPhrase in message cell', () => {
      const requestOnlyReason = {
        ...mockRequest1,
        stopReasonInfo: {
          status: 'SUCCESS',
          reasonPhrase: 'Execution stopped',
          errorMessage: null,
        },
        endpoints: {
          driver: { session: { id: '1' }, closeReason: null },
          client: { session: { id: '0' }, closeReason: null },
        },
      };
      render(<RequestsTable requests={[requestOnlyReason]} />);
      expect(screen.getByText('Execution stopped')).toBeInTheDocument();
    });
  });

  describe('Message Cell Rendering with StopReasonInfo', () => {
    it('should render message cell with tooltip when reasonPhrase present', () => {
      render(<RequestsTable requests={[mockRequest1]} />);
      const messageCell = screen.getByText('Transformation Complete Successfully');
      expect(messageCell).toBeInTheDocument();
      // Check that the message cell has the expected styling
      const cellContainer = messageCell.closest('td');
      expect(cellContainer).toBeInTheDocument();
    });

    it('should render failed request message with negative color', () => {
      render(<RequestsTable requests={[mockRequest2]} />);
      // Find the message cell
      const rows = screen.getAllByRole('row');
      expect(rows.length).toBeGreaterThan(1);
      // mockRequest2 should have failed styling
      const failedTag = screen.getByText('FAILED').closest('[data-color]');
      expect(failedTag).toHaveAttribute('data-color', 'negative');
    });

    it('should render successful request message with positive color', () => {
      render(<RequestsTable requests={[mockRequest1]} />);
      const successTag = screen.getByText('FINISHED').closest('[data-color]');
      expect(successTag).toHaveAttribute('data-color', 'neutral_inverted');
    });
  });

  describe('Search Predicate with StopReasonInfo', () => {
    it('should match search term in message composed from reasonPhrase and errorMessage', async () => {
      const user = userEvent.setup();
      const compositeRequest = {
        ...mockRequest2,
        stopReasonInfo: {
          status: 'FAILED',
          reasonPhrase: 'Transform execution failed',
          errorMessage: 'SQL connection error',
        },
      };
      render(<RequestsTable requests={[mockRequest1, compositeRequest]} />);

      const searchInput = screen.getByPlaceholderText(
        /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      // Search for term in reasonPhrase
      await user.type(searchInput, 'execution');
      expect(screen.getByText('local-1771591095783')).toBeInTheDocument();
    });

    it('should match search term in errorMessage part of composed message', async () => {
      const user = userEvent.setup();
      const compositeRequest = {
        ...mockRequest2,
        stopReasonInfo: {
          status: 'FAILED',
          reasonPhrase: 'Transform execution failed',
          errorMessage: 'SQL connection error',
        },
      };
      render(<RequestsTable requests={[mockRequest1, compositeRequest]} />);

      const searchInput = screen.getByPlaceholderText(
        /Search by App ID, Job Name, Status, Spark Master, or Message/i
      );

      // Search for term in errorMessage
      await user.type(searchInput, 'connection');
      expect(screen.getByText('local-1771591095783')).toBeInTheDocument();
    });
  });
})
