import { HvTypography, HvButton, HvContainer, HvGrid } from '@hitachivantara/uikit-react-core';
import { OAuthProvider } from './types';

interface LoginPageProps {
  readonly providers: OAuthProvider[];
  readonly onContinueAnonymous: () => void;
}

export default function LoginPage({ providers, onContinueAnonymous }: LoginPageProps) {
  const year = new Date().getFullYear();

  return (
    <HvContainer maxWidth={false} className="cosmic-login-container">
      {/* Cosmic Background Section - Full Page */}
      <HvGrid item className="cosmic-background-section">

        {/* Product Name */}
        <HvGrid item className="product-name-container">
          <HvTypography className="product-name-text">
            Spark Requests Dashboard
          </HvTypography>
        </HvGrid>
      </HvGrid>

      {/* Login Form Panel - Right Side Overlay */}
      <HvGrid item className="login-form-panel">
        <div className="login-form-wrapper">
          <HvTypography variant="title2" className="login-form-title">
            Log in to access admin features
          </HvTypography>

          {/* OAuth provider buttons */}
          <div className="login-idp-buttons">
            {providers.map( provider => (
              <HvButton
                key={provider.registrationId}
                component="a"
                href={`/oauth2/authorization/${provider.registrationId}`}
                className="login-idp-button"
              >
                <span>Sign in with {provider.name}</span>
              </HvButton>
            ) )}
          </div>

          {providers.length > 0 && (
            <div className="login-or-separator">
              <div className="login-or-line" />
              <HvTypography variant="caption1" className="login-or-text">
                OR
              </HvTypography>
              <div className="login-or-line" />
            </div>
          )}

          <HvButton
            variant="secondaryGhost"
            onClick={onContinueAnonymous}
            style={{ width: '100%' }}
          >
            Continue without login
          </HvButton>
        </div>

        {/* Footer */}
        <HvGrid container className="login-footer">
          <HvGrid item xs={12}>
            <HvTypography variant="body">Crosswalk Data</HvTypography>
            <HvTypography variant="caption1">
              Copyright &copy; {year} Crosswalk Data. All rights reserved.
            </HvTypography>
          </HvGrid>
        </HvGrid>
      </HvGrid>
    </HvContainer>
  );
}
