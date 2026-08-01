export const API_BASE_URL = import.meta.env.DEV
  ? 'http://localhost:8000'
  : '';

export function getApiUrl(path: string): string {
  return `${API_BASE_URL}${path}`;
}
