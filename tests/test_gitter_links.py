import unittest

from grimoire_elk.enriched.gitter import GitterEnrich


class TestGitterIssueLinks(unittest.TestCase):

    def setUp(self):
        self.backend = GitterEnrich.__new__(GitterEnrich)

    def test_missing_link(self):
        issues = [{'repo': 'org/repo', 'number': '1'}, {'repo': 'org/repo', 'number': '2'}]
        self.backend.extract_issues(issues, '<a href="https://github.com/org/repo/issues/1">one</a>')
        self.assertEqual(issues[0]['is_issue'], 'org/repo #1')
        self.assertNotIn('url', issues[1])

    def test_short_unrelated_link(self):
        issues = [{'repo': 'org/repo', 'number': '1'}]
        self.backend.extract_issues(issues, '<a href="x">other</a>')
        self.assertEqual(issues, [{'repo': 'org/repo', 'number': '1'}])

    def test_unrelated_and_reordered_links(self):
        issues = [{'repo': 'org/repo', 'number': '1'}, {'repo': 'org/repo', 'number': '2'}]
        html = ('<a href="https://example.com/">other</a>'
                '<a href="https://github.com/org/repo/pull/2">two</a>'
                '<a href="https://github.com/org/repo/issues/1">one</a>')
        self.backend.extract_issues(issues, html)
        self.assertEqual(issues[0]['is_issue'], 'org/repo #1')
        self.assertEqual(issues[1]['is_pull'], 'org/repo #2')
        self.assertEqual(issues[1]['url'], 'https://github.com/org/repo/pull/2')

    def test_same_number_different_repository(self):
        issues = [{'repo': 'one/repo', 'number': '1'}, {'repo': 'two/repo', 'number': '1'}]
        self.backend.extract_issues(issues, '<a href="https://github.com/two/repo/pull/1">one</a>')
        self.assertNotIn('url', issues[0])
        self.assertEqual(issues[1]['is_pull'], 'two/repo #1')

    def test_missing_repository(self):
        issues = [{'number': '1'}, {'repo': 'org/repo', 'number': '2'}]
        self.backend.extract_issues(issues, '<a href="https://github.com/org/repo/issues/2">two</a>')
        self.assertNotIn('url', issues[0])
        self.assertEqual(issues[1]['is_issue'], 'org/repo #2')

    def test_malformed_link_before_valid_link(self):
        issues = [{'repo': 'org/repo', 'number': '1'}]
        html = ('<a href="https://[invalid">bad</a>'
                '<a href="https://github.com/org/repo/issues/1">one</a>')
        self.backend.extract_issues(issues, html)
        self.assertEqual(issues[0]['is_issue'], 'org/repo #1')

    def test_link_fragment_and_trailing_slash(self):
        issues = [{'repo': 'org/repo', 'number': '1'}]
        url = 'https://github.com/org/repo/issues/1/?test=1#issuecomment-1'
        self.backend.extract_issues(issues, '<a href="' + url + '">one</a>')
        self.assertEqual(issues[0]['is_issue'], 'org/repo #1')
        self.assertEqual(issues[0]['url'], url)

    def test_no_links(self):
        issues = [{'repo': 'org/repo', 'number': '1'}]
        self.backend.extract_issues(issues, 'No link')
        self.assertNotIn('url', issues[0])

    def test_other_host_and_non_issue_path(self):
        issues = [{'repo': 'org/repo', 'number': '1'}]
        html = ('<a href="https://example.com/org/repo/issues/1">other host</a>'
                '<a href="https://github.com/org/repo/commit/1">commit</a>')
        self.backend.extract_issues(issues, html)
        self.assertNotIn('url', issues[0])
