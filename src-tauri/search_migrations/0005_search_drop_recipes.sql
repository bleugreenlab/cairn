-- Recipe files are retired: nothing indexes them, and no kind decodes their rows.
DELETE FROM search_documents WHERE kind = 'recipe';
