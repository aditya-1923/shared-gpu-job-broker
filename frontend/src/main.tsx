import React from 'react'; import ReactDOM from 'react-dom/client'; import { CssBaseline, ThemeProvider, createTheme } from '@mui/material'; import App from './App';
const theme=createTheme({palette:{mode:'light',primary:{main:'#2457c5'},background:{default:'#f5f7fb'}},shape:{borderRadius:12},typography:{fontFamily:'Inter, Roboto, Arial, sans-serif'}});
ReactDOM.createRoot(document.getElementById('root')!).render(<React.StrictMode><ThemeProvider theme={theme}><CssBaseline/><App/></ThemeProvider></React.StrictMode>);
